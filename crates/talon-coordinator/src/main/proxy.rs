use super::*;

/// Bound on establishing a proxied worker connection (#318). Keep this short:
/// trying the next worker beats waiting on an unreachable one.
const PROXY_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default total budget for trying all workers for one proxied request.
const PROXY_REQUEST_BUDGET: Duration = Duration::from_secs(5);

/// Total budget for trying all workers for a listing. Listing drains multiple
/// backend pages, so it needs more time than single-operation RPCs. This is one
/// shared deadline across retries—not 25 seconds per worker—and leaves headroom
/// inside the FUSE client's default 30-second coordinator exchange deadline.
const LIST_OBJECTS_PROXY_BUDGET: Duration = Duration::from_secs(25);

pub(super) const MAX_CONCURRENT_WORKER_PROXY_REQUESTS: usize = 64;
pub(super) const MAX_IDLE_WORKER_PROXY_CONNECTIONS: usize = 64;
// Retire idle sockets before the worker's 30-second frame-read deadline.
pub(super) const WORKER_PROXY_IDLE_TTL: Duration = Duration::from_secs(20);

/// Minimum time preserved for each worker that has not yet been attempted.
/// When the request budget cannot cover this reserve, attempts share the
/// remaining time evenly instead.
const MIN_PROXY_RETRY_RESERVE: Duration = Duration::from_secs(1);

/// Keep aggregated worker diagnostics comfortably below the 1 MiB control
/// payload cap even when a worker returns an unusually large rejection detail.
pub(super) const MAX_PROXY_ATTEMPT_ERRORS_BYTES: usize = 8 * 1024;

/// Prevent one oversized worker rejection from consuming the whole aggregate
/// and hiding diagnostics from workers attempted afterward.
const MAX_PROXY_ATTEMPT_ERROR_BYTES: usize = 1024;

struct IdleWorkerConnection {
    stream: TcpStream,
    returned_at: Instant,
}

#[derive(Default)]
struct WorkerProxyIdleState {
    by_address: HashMap<String, Vec<IdleWorkerConnection>>,
    total: usize,
    /// `None` for direct/test calls that supply an explicit worker list. The
    /// normal membership-driven path installs the current address set so a
    /// request that finishes after removal cannot put its old socket back.
    allowed_addresses: Option<HashSet<String>>,
}

/// Exclusive-checkout pool for coordinator -> worker request/response traffic.
///
/// A connection is returned only after a complete, successfully decoded
/// exchange. No multiplexing is needed: the checkout owner is the sole user of
/// the stream until it releases it, preserving the protocol's ordered framing.
pub(super) struct WorkerProxyPool {
    idle: Mutex<WorkerProxyIdleState>,
    max_idle: usize,
    idle_ttl: Duration,
}

impl WorkerProxyPool {
    pub(super) fn new(max_idle: usize, idle_ttl: Duration) -> Self {
        Self {
            idle: Mutex::new(WorkerProxyIdleState::default()),
            max_idle,
            idle_ttl,
        }
    }

    fn lock_idle(&self) -> std::sync::MutexGuard<'_, WorkerProxyIdleState> {
        self.idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn prune_expired(&self, state: &mut WorkerProxyIdleState) {
        let idle_ttl = self.idle_ttl;
        state.by_address.retain(|_, bucket| {
            bucket.retain(|idle| idle.returned_at.elapsed() < idle_ttl);
            !bucket.is_empty()
        });
        state.total = state.by_address.values().map(Vec::len).sum();
    }

    fn checkout(&self, address: &str) -> Option<TcpStream> {
        let mut state = self.lock_idle();
        let mut stream = None;
        let mut removed = 0;
        if let Some(bucket) = state.by_address.get_mut(address) {
            while let Some(idle) = bucket.pop() {
                removed += 1;
                if idle.returned_at.elapsed() < self.idle_ttl {
                    stream = Some(idle.stream);
                    break;
                }
            }
        }
        state.total -= removed;
        if state.by_address.get(address).is_some_and(Vec::is_empty) {
            state.by_address.remove(address);
        }
        stream
    }

    fn release(&self, address: &str, stream: TcpStream) {
        let mut state = self.lock_idle();
        if state.total >= self.max_idle {
            self.prune_expired(&mut state);
        }
        if state.total >= self.max_idle
            || state
                .allowed_addresses
                .as_ref()
                .is_some_and(|allowed| !allowed.contains(address))
        {
            return;
        }
        state
            .by_address
            .entry(address.to_owned())
            .or_default()
            .push(IdleWorkerConnection {
                stream,
                returned_at: Instant::now(),
            });
        state.total += 1;
    }

    /// Drop idle sockets for workers no longer present in the authoritative
    /// membership snapshot. Checked-out sockets finish normally and are
    /// rejected on release once the pool observes the new membership.
    pub(super) fn retain_workers(&self, addresses: &HashSet<String>) {
        let mut state = self.lock_idle();
        self.prune_expired(&mut state);
        state
            .by_address
            .retain(|address, _| addresses.contains(address));
        state.total = state.by_address.values().map(Vec::len).sum();
        state.allowed_addresses = Some(addresses.clone());
    }

    #[cfg(test)]
    pub(super) fn idle_count(&self, address: &str) -> usize {
        self.lock_idle().by_address.get(address).map_or(0, Vec::len)
    }
}

pub(super) fn proxy_request_budget(message: &ControlMessage) -> Duration {
    talon_transport::request_timeout(match message {
        ControlMessage::ListObjects { .. } => LIST_OBJECTS_PROXY_BUDGET,
        _ => PROXY_REQUEST_BUDGET,
    })
}

/// Give one serial attempt most of the time still available while preserving a
/// minimum retry window for every worker that follows.
///
/// This lets a listing use nearly all of its 25-second budget to drain backend
/// pages: with two workers the first gets up to 24 seconds, rather than an even
/// 12.5-second split. A silent worker still cannot consume the one-second retry
/// reserve. Fast failures donate all unused time to later workers. When the
/// remaining budget is tight, clamp each reservation to the current fair share;
/// this degrades smoothly to an even split without starving the current worker.
pub(super) fn proxy_attempt_budget(remaining: Duration, workers_remaining: usize) -> Duration {
    debug_assert!(workers_remaining > 0);
    let divisor = u32::try_from(workers_remaining).unwrap_or(u32::MAX);
    let later_workers = divisor.saturating_sub(1);
    let fair_share = remaining / divisor;
    let reserve_per_later = MIN_PROXY_RETRY_RESERVE.min(fair_share);
    let retry_reserve = reserve_per_later.saturating_mul(later_workers);
    remaining.saturating_sub(retry_reserve)
}

pub(super) fn append_proxy_attempt_error(errors: &mut String, error: &str) {
    let separator = if errors.is_empty() { "" } else { "; " };
    let remaining = MAX_PROXY_ATTEMPT_ERRORS_BYTES.saturating_sub(errors.len());
    if remaining <= separator.len() {
        return;
    }
    errors.push_str(separator);

    let remaining =
        (MAX_PROXY_ATTEMPT_ERRORS_BYTES - errors.len()).min(MAX_PROXY_ATTEMPT_ERROR_BYTES);
    if error.len() <= remaining {
        errors.push_str(error);
        return;
    }

    const TRUNCATED: &str = "...";
    let mut end = remaining.saturating_sub(TRUNCATED.len()).min(error.len());
    while !error.is_char_boundary(end) {
        end -= 1;
    }
    errors.push_str(&error[..end]);
    if remaining >= TRUNCATED.len() {
        errors.push_str(TRUNCATED);
    }
}

impl Coordinator {
    pub(super) fn refresh_worker_proxy_membership(&self) {
        let addresses: HashSet<_> = self
            .service
            .membership()
            .snapshot()
            .into_iter()
            .filter(|node| node.role == NodeRole::Worker && !node.address.is_empty())
            .map(|node| node.address)
            .collect();
        self.worker_proxy_pool.retain_workers(&addresses);
    }

    /// Forward a message to any healthy worker and return its reply (#318).
    ///
    /// `StatObject` needs backend credentials, which only workers hold. Giving
    /// the coordinator its own credentials would duplicate secret distribution
    /// for one read-only call, so it proxies instead.
    ///
    /// Any worker will do: a stat is independent of where the object's blocks
    /// live. That is what breaks the circularity a client would otherwise hit —
    /// it needs a version to compute placement, but placement to pick a worker.
    ///
    /// Workers are tried in membership order until one answers, so a single
    /// unreachable worker does not fail the request.
    pub(super) fn metadata_failure(
        &self,
        code: talon_transport::DataErrorCode,
        message: String,
    ) -> ControlMessage {
        ControlMessage::ControlFailure { code, message }
    }

    pub(super) async fn proxy_to_worker(&self, message: ControlMessage) -> ControlMessage {
        use talon_core::worker_membership::InstanceState;
        let workers: Vec<_> = match self.observability.membership_for_query().await {
            Ok(view) => view
                .workers
                .into_iter()
                .filter_map(|worker| match worker.state {
                    InstanceState::Serving { address, .. } => Some(NodeInfo {
                        id: talon_core::NodeId::new(worker.member.worker_id),
                        address,
                        role: NodeRole::Worker,
                    }),
                    _ => None,
                })
                .collect(),
            Err(error) => {
                return self.metadata_failure(state_error_code(&error), error.to_string())
            }
        };
        if !self.observability.is_ready() || workers.is_empty() {
            return self.metadata_failure(
                talon_transport::DataErrorCode::Unavailable,
                "no worker available to serve the request".into(),
            );
        }
        self.proxy_to_workers(&workers, message).await
    }

    /// Try workers in order, treating both transport errors and explicit worker
    /// rejections as retryable. A worker can be ready enough to advertise but
    /// still reject a request that a later healthy worker can serve.
    pub(super) async fn proxy_to_workers(
        &self,
        workers: &[NodeInfo],
        message: ControlMessage,
    ) -> ControlMessage {
        let budget = proxy_request_budget(&message);
        self.proxy_to_workers_with_budget(workers, message, budget)
            .await
    }

    /// Proxy under one deadline shared by every serial worker attempt.
    ///
    /// Each attempt receives the remaining total budget minus a small reserve
    /// for every later worker. This prevents a silent first worker from
    /// consuming the whole request while leaving long-running listings most of
    /// their 25-second budget.
    pub(super) async fn proxy_to_workers_with_budget(
        &self,
        workers: &[NodeInfo],
        message: ControlMessage,
        budget: Duration,
    ) -> ControlMessage {
        let deadline = tokio::time::Instant::now() + budget;
        let mut attempt_errors = String::new();
        let mut tried = 0;
        let mut unclassified_rejection = false;
        for (index, worker) in workers.iter().enumerate() {
            let now = tokio::time::Instant::now();
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                break;
            }
            let workers_remaining = workers.len() - index;
            let attempt_budget = proxy_attempt_budget(remaining, workers_remaining);
            let attempt_deadline = now + attempt_budget;
            tried += 1;
            let attempt = tokio::time::timeout_at(
                attempt_deadline,
                self.round_trip_worker(&worker.address, &message, attempt_deadline),
            )
            .await;
            match attempt {
                Err(_) => append_proxy_attempt_error(
                    &mut attempt_errors,
                    &format!(
                        "{}: worker attempt timed out after {attempt_budget:?}",
                        worker.address
                    ),
                ),
                Ok(Ok(ControlMessage::Ack { ok: false, detail })) => {
                    unclassified_rejection = true;
                    append_proxy_attempt_error(
                        &mut attempt_errors,
                        &format!(
                            "{}: worker rejected request: {}",
                            worker.address,
                            detail.unwrap_or_else(|| "no detail provided".into())
                        ),
                    );
                }
                Ok(Ok(reply)) => return reply,
                Ok(Err(e)) => {
                    let code = metadata_transport_code(&e);
                    if !matches!(
                        code,
                        talon_transport::DataErrorCode::Unavailable
                            | talon_transport::DataErrorCode::Timeout
                    ) {
                        return ControlMessage::ControlFailure {
                            code,
                            message: e.to_string(),
                        };
                    }
                    append_proxy_attempt_error(
                        &mut attempt_errors,
                        &format!("{}: {e}", worker.address),
                    );
                }
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
        }
        if !unclassified_rejection {
            return ControlMessage::ControlFailure {
                code: if tokio::time::Instant::now() >= deadline {
                    talon_transport::DataErrorCode::Timeout
                } else {
                    talon_transport::DataErrorCode::Unavailable
                },
                message: format!("no serving worker completed metadata request: {attempt_errors}"),
            };
        }
        ControlMessage::Ack {
            ok: false,
            detail: Some(format!(
                "no worker served the request ({tried}/{} tried within {budget:?}); attempt errors: {}",
                workers.len(),
                if attempt_errors.is_empty() {
                    "unknown"
                } else {
                    &attempt_errors
                }
            )),
        }
    }

    /// One request/response against a worker's data-plane port.
    async fn round_trip_worker(
        &self,
        address: &str,
        message: &ControlMessage,
        attempt_deadline: tokio::time::Instant,
    ) -> anyhow::Result<ControlMessage> {
        talon_telemetry::observe("talon.rpc", "client", async {
            let _permit =
                tokio::time::timeout_at(attempt_deadline, self.worker_proxy_slots.acquire())
                    .await
                    .map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "worker proxy concurrency wait exhausted attempt budget",
                        )
                    })?
                    .map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::NotConnected,
                            "worker proxy concurrency limiter closed",
                        )
                    })?;

            if let Some(stream) = self.worker_proxy_pool.checkout(address) {
                match Self::exchange_with_worker(stream, address, message, attempt_deadline).await {
                    Ok((stream, reply)) => {
                        self.worker_proxy_pool.release(address, stream);
                        return Ok(reply);
                    }
                    Err(reused_error) => {
                        if !matches!(
                            metadata_transport_code(&reused_error),
                            talon_transport::DataErrorCode::Unavailable
                                | talon_transport::DataErrorCode::Timeout
                        ) {
                            return Err(reused_error);
                        }
                        // The peer may have closed an otherwise healthy socket
                        // while it sat idle. Retry only this transport exchange on
                        // a fresh connection and keep the same attempt deadline.
                        let stream = Self::connect_worker(address, attempt_deadline).await?;
                        return match Self::exchange_with_worker(
                            stream,
                            address,
                            message,
                            attempt_deadline,
                        )
                        .await
                        {
                            Ok((stream, reply)) => {
                                self.worker_proxy_pool.release(address, stream);
                                Ok(reply)
                            }
                            Err(fresh_error) => Err(fresh_error),
                        };
                    }
                }
            }

            let stream = Self::connect_worker(address, attempt_deadline).await?;
            match Self::exchange_with_worker(stream, address, message, attempt_deadline).await {
                Ok((stream, reply)) => {
                    self.worker_proxy_pool.release(address, stream);
                    Ok(reply)
                }
                Err(error) => Err(error),
            }
        })
        .await
    }

    async fn connect_worker(
        address: &str,
        attempt_deadline: tokio::time::Instant,
    ) -> anyhow::Result<TcpStream> {
        let remaining = attempt_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "worker attempt budget exhausted before connecting",
            )
            .into());
        }
        let connect_timeout = PROXY_CONNECT_TIMEOUT.min(remaining);
        tokio::time::timeout(connect_timeout, TcpStream::connect(address))
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("connect timed out after {connect_timeout:?}"),
                )
            })?
            .map_err(Into::into)
    }

    async fn exchange_with_worker(
        mut stream: TcpStream,
        address: &str,
        message: &ControlMessage,
        attempt_deadline: tokio::time::Instant,
    ) -> anyhow::Result<(TcpStream, ControlMessage)> {
        let mut buf = codec::encode(0, message)?;
        let namespace = REQUEST_NAMESPACE.try_with(Clone::clone).unwrap_or_default();
        talon_transport::envelope::outbound_namespace(&mut buf, address, &namespace)?;
        stream.write_all(&buf).await?;
        stream.flush().await?;

        let remaining = attempt_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "worker attempt budget exhausted before reading response",
            )
            .into());
        }
        let (header, payload) = tokio::time::timeout(
            remaining,
            talon_transport::read_frame(&mut stream, remaining),
        )
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "worker response did not arrive within its attempt budget",
            )
        })??;
        let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
        full.extend_from_slice(&header.encode());
        full.extend_from_slice(&payload);
        let (_, reply) = codec::decode(&full)?;
        if !matches!(
            (message, &reply),
            (
                ControlMessage::StatObject { .. },
                ControlMessage::ObjectStat { .. }
            ) | (
                ControlMessage::ListObjects { .. },
                ControlMessage::ObjectList { .. }
            ) | (
                _,
                ControlMessage::Ack { ok: false, .. } | ControlMessage::ControlFailure { .. }
            )
        ) {
            anyhow::bail!("unexpected metadata worker response: {reply:?}");
        }
        if matches!(&reply, ControlMessage::Ack { ok: false, .. }) {
            talon_telemetry::outcome("error");
        }
        Ok((stream, reply))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn proxy_idle_pool_bounds_all_addresses_and_rejects_departed_workers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = WorkerProxyPool::new(2, WORKER_PROXY_IDLE_TTL);
        let mut peers = Vec::new();
        for address in ["worker-a", "worker-b", "worker-c"] {
            let stream = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            peers.push(listener.accept().await.unwrap().0);
            pool.release(address, stream);
        }
        assert_eq!(pool.lock_idle().total, 2);
        assert_eq!(pool.idle_count("worker-c"), 0);
        pool.lock_idle().by_address.get_mut("worker-a").unwrap()[0].returned_at =
            Instant::now() - Duration::from_secs(21);
        assert!(pool.checkout("worker-a").is_none());
        let active = pool.checkout("worker-b").unwrap();
        pool.retain_workers(&HashSet::new());
        pool.release("worker-b", active);
        assert_eq!(pool.lock_idle().total, 0);
        assert!(pool.lock_idle().by_address.is_empty());
    }
}
