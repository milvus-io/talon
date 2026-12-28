//! Shared coordinator observability state: readiness gating, state-store
//! access with deadlines, advertised capabilities, and the leased status
//! record.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use talon_core::{
    NodeHealth, NodeInfo, NodeMetricsSnapshot, NodeRole, NodeStatus, NODE_STATUS_SCHEMA_VERSION,
};
use talon_metadata::{ClusterCapabilities, MetadataStore};

use super::metrics::CoordinatorMetrics;
use super::now_unix_ms;
use crate::state_store::registry::matches_heartbeat;
use crate::{ClusterSnapshot, ClusterStateStore, StateStoreError, StateStoreResult, WriteResult};

#[cfg(test)]
use crate::MemoryStateStore;

#[cfg(test)]
use talon_core::NodeId;

/// Shared coordinator observability and state-store access.
pub struct CoordinatorObservability {
    cluster_id: String,
    node: NodeInfo,
    admin_address: String,
    incarnation_id: String,
    started_at_unix_ms: u64,
    pub(crate) started: Instant,
    sequence: AtomicU64,
    ready: AtomicBool,
    /// Whether a state-store operation has failed since the last successful
    /// membership reconciliation.
    state_store_degraded: AtomicBool,
    /// Monotonic timestamp of the last snapshot that was actually installed
    /// into placement membership. Zero means no successful reconciliation.
    last_membership_refresh_elapsed_ms: AtomicU64,
    /// How long the installed last-good membership remains authoritative after
    /// a transient state-store failure.
    state_failure_grace: Duration,
    pub(crate) shutting_down: AtomicBool,
    shutdown: Arc<talon_transport::shutdown::Shutdown>,
    listeners_ready: AtomicBool,
    request_timeout: Duration,
    pub(crate) metrics: CoordinatorMetrics,
    store: Arc<dyn ClusterStateStore>,
    last_discovery: RwLock<Option<(talon_core::worker_membership::WorkerDiscovery, Instant)>>,
    heartbeats: Mutex<super::heartbeats::Heartbeats>,
    // Serialize snapshot installation and slow-path admission. The heartbeat
    // fast path never waits for this lock or performs backend I/O.
    membership_refresh: tokio::sync::Mutex<()>,
    /// What this cluster advertises, and the store that backs it.
    ///
    /// `advertised` and `revision` are fixed at construction: they describe the
    /// deployment's configuration. Reachability is not part of that -- ADR 0003
    /// §6 requires "not configured" and "configured but unreachable" to be
    /// separable *during an incident*, which a value sampled once at startup
    /// cannot do. The background metadata monitor updates it.
    capabilities: ClusterCapabilities,
    /// Current reachability of the metadata store.
    ///
    /// Kept beside `capabilities` rather than inside it so a reachability change
    /// cannot be mistaken for a capability change: the revision must not advance
    /// when a store blips, or every outage would look like a reconfiguration and
    /// invalidate every client's cached capability set.
    metadata_reachable: AtomicBool,
}

impl CoordinatorObservability {
    /// Create observability state over the selected shared-state backend.
    pub fn new(
        cluster_id: String,
        node: NodeInfo,
        admin_address: String,
        request_timeout: Duration,
        store: Arc<dyn ClusterStateStore>,
    ) -> std::io::Result<Self> {
        Ok(Self {
            cluster_id,
            node,
            admin_address,
            incarnation_id: generate_incarnation_id()?,
            started_at_unix_ms: now_unix_ms(),
            started: Instant::now(),
            last_discovery: RwLock::new(None),
            heartbeats: Mutex::new(Default::default()),
            membership_refresh: tokio::sync::Mutex::new(()),
            sequence: AtomicU64::new(0),
            ready: AtomicBool::new(false),
            state_store_degraded: AtomicBool::new(false),
            last_membership_refresh_elapsed_ms: AtomicU64::new(0),
            state_failure_grace: Duration::ZERO,
            shutting_down: AtomicBool::new(false),
            shutdown: Arc::default(),
            listeners_ready: AtomicBool::new(true),
            request_timeout,
            metrics: CoordinatorMetrics::new(),
            store,
            // A coordinator with no metadata store advertises nothing. ADR 0003
            // §1 keeps that a complete, supported deployment rather than a
            // degraded one, so this is the correct default and not a
            // placeholder.
            capabilities: ClusterCapabilities::none(),
            metadata_reachable: AtomicBool::new(true),
        })
    }

    /// Attach the capability set this cluster advertises.
    ///
    /// Builder-style so a coordinator without a metadata store needs no change:
    /// omitting this leaves the empty set from [`ClusterCapabilities::none`].
    #[must_use]
    pub fn with_capabilities(mut self, capabilities: ClusterCapabilities) -> Self {
        self.metadata_reachable = AtomicBool::new(capabilities.store_reachable);
        self.capabilities = capabilities;
        self
    }

    /// Keep serving the last successfully reconciled membership through a
    /// short shared-state disturbance.
    ///
    /// The grace is intentionally bounded: once it expires, or before any
    /// snapshot has been installed, authoritative reads fail closed. A later
    /// successful readiness probe alone cannot restore service; only a
    /// successful membership reconciliation can prove that local placement
    /// state is current again.
    #[must_use]
    pub fn with_state_failure_grace(mut self, grace: Duration) -> Self {
        self.state_failure_grace = grace;
        self
    }

    /// Capabilities this cluster advertises.
    ///
    /// ADR 0003 §4 requires these to be discoverable "without attempting an
    /// operation", which is what the management API endpoint is for.
    pub fn capabilities(&self) -> ClusterCapabilities {
        ClusterCapabilities {
            advertised: self.capabilities.advertised,
            // Deliberately unchanged by reachability: a store blip is not a
            // reconfiguration, and advancing this would invalidate every
            // client's cached capability set on every outage.
            revision: self.capabilities.revision,
            store_reachable: self.metadata_reachable.load(Ordering::Acquire),
        }
    }

    /// Refresh capability reachability from the background metadata monitor.
    pub async fn refresh_metadata_reachability(&self, store: &dyn MetadataStore) {
        let reachable = match tokio::time::timeout(self.request_timeout, store.check_ready()).await
        {
            Ok(Ok(health)) => health.ready,
            Ok(Err(_)) | Err(_) => false,
        };
        let previous = self.metadata_reachable.swap(reachable, Ordering::AcqRel);
        if previous != reachable {
            // Logged at the transition rather than every sample, and separately
            // from the "not configured" case, so an incident can tell an outage
            // from a deployment choice (§6).
            if reachable {
                tracing::info!(
                    capabilities = %self.capabilities.advertised,
                    "metadata store reachable again; TMS-backed features restored"
                );
            } else {
                tracing::warn!(
                    capabilities = %self.capabilities.advertised,
                    "metadata store became unreachable; TMS-backed features fail closed"
                );
            }
        }
    }

    /// Coordinator metric handles.
    pub fn metrics(&self) -> &CoordinatorMetrics {
        &self.metrics
    }

    /// Selected state store.
    pub fn store(&self) -> &Arc<dyn ClusterStateStore> {
        &self.store
    }

    /// Logical cluster accepted by status heartbeats.
    pub fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    /// Current process incarnation bound into privileged control updates.
    pub fn incarnation_id(&self) -> &str {
        &self.incarnation_id
    }

    /// Stable coordinator node identity.
    pub fn node_id(&self) -> &str {
        &self.node.id.0
    }

    fn elapsed_marker_ms(&self) -> u64 {
        let elapsed = self.started.elapsed().as_millis();
        u64::try_from(elapsed.min(u128::from(u64::MAX - 1))).unwrap_or(u64::MAX - 1) + 1
    }

    fn membership_within_failure_grace(&self) -> bool {
        if self.state_failure_grace.is_zero() {
            return false;
        }
        let refreshed = self
            .last_membership_refresh_elapsed_ms
            .load(Ordering::Acquire);
        if refreshed == 0 {
            return false;
        }
        let age_ms = self.elapsed_marker_ms().saturating_sub(refreshed);
        Duration::from_millis(age_ms) <= self.state_failure_grace
    }

    fn record_state_store_failure(&self) {
        self.state_store_degraded.store(true, Ordering::Release);
        self.ready
            .store(self.membership_within_failure_grace(), Ordering::Release);
    }

    fn record_membership_refresh(&self) {
        self.last_membership_refresh_elapsed_ms
            .store(self.elapsed_marker_ms(), Ordering::Release);
        self.state_store_degraded.store(false, Ordering::Release);
        self.ready.store(true, Ordering::Release);
    }

    /// Whether authoritative shared state is currently ready.
    pub fn set_listeners_ready(&self, ready: bool) {
        self.listeners_ready.store(ready, Ordering::Release);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
            && self
                .last_discovery
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .map_or(true, |(_, refreshed)| {
                    refreshed.elapsed() < self.discovery_max_age()
                })
            && self.listeners_ready.load(Ordering::Acquire)
            && (!self.state_store_degraded.load(Ordering::Acquire)
                || self.membership_within_failure_grace())
            && !self.shutting_down.load(Ordering::Acquire)
    }

    /// Read-only readiness check with deadline.
    pub async fn check_ready(&self) -> StateStoreResult<()> {
        let started = Instant::now();
        let result =
            match tokio::time::timeout(self.request_timeout, self.store.check_ready()).await {
                Ok(result) => result.map(|_| ()),
                Err(_) => Err(StateStoreError::Timeout {
                    backend: self.store.backend(),
                }),
            };
        self.metrics
            .record_state("readiness", &result, started.elapsed());
        if result.is_err() {
            self.record_state_store_failure();
        } else if self.state_store_degraded.load(Ordering::Acquire) {
            // Store reachability alone does not make the installed membership
            // current. Keep the bounded last-good state until reconcile has
            // successfully installed a fresh snapshot.
            self.ready
                .store(self.membership_within_failure_grace(), Ordering::Release);
        } else {
            self.ready.store(true, Ordering::Release);
        }
        result
    }

    /// Upsert a leased node status with metrics and deadline.
    pub async fn upsert_status(
        &self,
        status: NodeStatus,
        lease_ttl: Duration,
    ) -> StateStoreResult<WriteResult> {
        if status.node.role == NodeRole::Worker {
            return self
                .publish_instance(
                    status,
                    lease_deadline(tokio::time::Instant::now(), lease_ttl)?,
                )
                .await
                .map(|(result, _)| result);
        }
        let started = Instant::now();
        let result = match tokio::time::timeout(
            self.request_timeout,
            self.store.upsert_node(status, lease_ttl),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(StateStoreError::Timeout {
                backend: self.store.backend(),
            }),
        };
        self.metrics
            .record_state("upsert", &result, started.elapsed());
        if result.is_err() {
            self.record_state_store_failure();
        }
        result
    }

    /// Refresh live-node and snapshot-age gauges.
    pub async fn refresh_snapshot(&self) -> StateStoreResult<()> {
        let started = Instant::now();
        let result =
            match tokio::time::timeout(self.request_timeout, self.store.snapshot(&self.cluster_id))
                .await
            {
                Ok(result) => result,
                Err(_) => Err(StateStoreError::Timeout {
                    backend: self.store.backend(),
                }),
            };
        self.metrics
            .record_state("snapshot", &result, started.elapsed());
        match result {
            Ok(snapshot) => {
                self.metrics.update_snapshot(&snapshot);
                Ok(())
            }
            Err(error) => {
                self.record_state_store_failure();
                Err(error)
            }
        }
    }

    pub async fn worker_discovery(
        &self,
    ) -> StateStoreResult<talon_core::worker_membership::WorkerDiscovery> {
        use talon_core::worker_membership::*;
        let view = tokio::time::timeout(self.request_timeout, async {
            let registry = self.store.member_registry(&self.cluster_id).await?.value;
            let instances = self.store.instance_snapshot(&self.cluster_id).await?;
            Ok::<_, StateStoreError>(WorkerDiscovery::retained(&registry, &instances.nodes))
        })
        .await
        .map_err(|_| StateStoreError::Timeout {
            backend: self.store.backend(),
        })??;
        self.metrics.update_worker_discovery(&view);
        Ok(view)
    }

    fn discovery_max_age(&self) -> Duration {
        if self.state_failure_grace.is_zero() {
            self.request_timeout
        } else {
            self.state_failure_grace
        }
    }

    /// Serve the last installed observation without a backend round trip.
    /// Periodic reconciliation alone renews its bounded validity.
    pub async fn membership_for_query(
        &self,
    ) -> StateStoreResult<talon_core::worker_membership::WorkerDiscovery> {
        if !self.is_ready() {
            return Err(StateStoreError::Unavailable {
                backend: self.store.backend(),
                detail: "coordinator not ready".into(),
            });
        }
        let cached = self
            .last_discovery
            .read()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((view, refreshed)) = cached.as_ref() {
            let remaining = self.discovery_max_age().saturating_sub(refreshed.elapsed());
            if remaining.as_millis() > 0 {
                let mut view = view.clone();
                view.valid_for_ms = view.valid_for_ms.min(remaining.as_millis() as u64);
                return Ok(view);
            }
        }
        Err(StateStoreError::Unavailable {
            backend: self.store.backend(),
            detail: "membership cache requires refresh".into(),
        })
    }

    fn buffer_instance(
        &self,
        status: &NodeStatus,
        ttl: Duration,
    ) -> Option<StateStoreResult<bool>> {
        if !self.is_ready() || !self.membership_cache_is_fresh() {
            return None;
        }
        self.heartbeats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .receive(status, ttl)
            .map(|result| {
                result.map_err(|()| {
                    crate::state_store::registry::invalid(
                        self.store.backend(),
                        "stale instance heartbeat",
                    )
                })
            })
    }

    fn membership_cache_is_fresh(&self) -> bool {
        self.last_discovery
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|(_, refreshed)| refreshed.elapsed() < self.discovery_max_age())
    }

    /// Accept an unchanged admitted instance in memory, or synchronously admit
    /// a new/changed instance and install its routing observation before Ack.
    /// The second result says whether proxy membership needs refreshing.
    pub async fn receive_instance(
        &self,
        status: NodeStatus,
        ttl: Duration,
        membership: &crate::Membership,
    ) -> StateStoreResult<(bool, bool)> {
        let received = tokio::time::Instant::now();
        let deadline = lease_deadline(received, ttl)?;
        status.validate()?;
        if status.cluster_id != self.cluster_id || status.node.role != NodeRole::Worker {
            return Err(crate::state_store::registry::invalid(
                self.store.backend(),
                "invalid worker instance cluster or role",
            ));
        }
        self.check_cached_sequence(&status)?;
        if let Some(result) = self.buffer_instance(&status, ttl) {
            return result.map(|serving| (serving, false));
        }
        // Queueing is part of the request budget. A disconnected caller's
        // report must not wait indefinitely and then acquire a fresh lease.
        let result = tokio::time::timeout(self.request_timeout, async {
            let _refresh = self.membership_refresh.lock().await;
            self.check_cached_sequence(&status)?;
            if let Some(result) = self.buffer_instance(&status, ttl) {
                return result.map(|serving| (serving, false));
            }
            let (written, _) = self.publish_instance(status.clone(), deadline).await?;
            let instances = self.reconcile_membership_inner(membership).await?;
            // A peer may have replaced this report between publication and
            // reconciliation, even without changing the serving address.
            if !instances
                .iter()
                .any(|stored| matches_heartbeat(stored, &status))
            {
                return Ok((false, true));
            }
            let cached = self
                .last_discovery
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let Some(worker) = cached.as_ref().and_then(|(view, _)| {
                view.workers.iter().find(|worker| {
                    worker.member.worker_id == status.node.id.0
                        && worker.member.zone.as_ref()
                            == status.labels.get(talon_core::NODE_ZONE_LABEL)
                })
            }) else {
                // An unregistered instance is visible to management only.
                // It cannot renew a lease through the admitted heartbeat cache.
                return Ok((false, true));
            };
            let serving = talon_core::worker_membership::WorkerDiscovery::is_serving_candidate(
                &status,
            ) && matches!(
                &worker.state,
                talon_core::worker_membership::InstanceState::Serving { instance_id, address }
                    if instance_id == &status.incarnation_id && address == &status.node.address
            );
            if written.disposition == crate::WriteDisposition::Applied {
                self.heartbeats
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .admit(status, ttl, received.into_std(), serving);
            }
            Ok((serving, true))
        })
        .await
        .unwrap_or_else(|_| {
            Err(StateStoreError::Timeout {
                backend: self.store.backend(),
            })
        });
        match &result {
            Ok(_)
            | Err(
                StateStoreError::InvalidRecord(_)
                | StateStoreError::InvalidRegistry { .. }
                | StateStoreError::InvalidLeaseTtl(_),
            ) => {}
            Err(_) => self.record_state_store_failure(),
        }
        result
    }

    fn check_cached_sequence(&self, status: &NodeStatus) -> StateStoreResult<()> {
        if self
            .heartbeats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_stale(status)
        {
            return Err(crate::state_store::registry::invalid(
                self.store.backend(),
                "stale instance heartbeat",
            ));
        }
        Ok(())
    }

    /// Publish coalesced reports independently of discovery reconciliation.
    /// Backend latency here must not block snapshot reads or new admissions.
    pub async fn publish_buffered_instances(&self) -> StateStoreResult<()> {
        let result = async {
            let registry = self.worker_registry().await?.value;
            self.flush_heartbeats(&registry).await
        }
        .await;
        if result.is_err() {
            self.record_state_store_failure();
        }
        result
    }

    async fn flush_heartbeats(
        &self,
        registry: &talon_core::worker_membership::MemberRegistry,
    ) -> StateStoreResult<()> {
        // One latest report per locally admitted instance, not a task per
        // heartbeat. Keep backend concurrency bounded independently of N.
        let pending = self
            .heartbeats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending(registry);
        let mut pending = pending.into_iter();
        let mut writes = tokio::task::JoinSet::new();
        loop {
            while writes.len() < 16 {
                let Some(heartbeat) = pending.next() else {
                    break;
                };
                let store = self.store.clone();
                let request_timeout = self.request_timeout;
                writes.spawn(async move {
                    let result = tokio::time::timeout(request_timeout, async {
                        let remaining = heartbeat.ttl.saturating_sub(heartbeat.received.elapsed());
                        if remaining.is_zero() {
                            return Ok(None);
                        }
                        let written = store
                            .upsert_instance(heartbeat.status.clone(), remaining)
                            .await?;
                        if written.disposition == crate::WriteDisposition::Stale {
                            return Ok(None);
                        }
                        let remaining = heartbeat.ttl.saturating_sub(heartbeat.received.elapsed());
                        if !remaining.is_zero() {
                            let mut status = heartbeat.status.clone();
                            status.ready &= heartbeat.serving;
                            store.upsert_node(status, remaining).await?;
                        }
                        Ok(Some(()))
                    })
                    .await
                    .unwrap_or_else(|_| {
                        Err(StateStoreError::Timeout {
                            backend: store.backend(),
                        })
                    });
                    (heartbeat, result)
                });
            }
            let Some(completed) = writes.join_next().await else {
                break;
            };
            let (heartbeat, result) = completed.map_err(|error| StateStoreError::Unavailable {
                backend: self.store.backend(),
                detail: format!("heartbeat publication task failed: {error}"),
            })?;
            let mut cache = self.heartbeats.lock().unwrap_or_else(|e| e.into_inner());
            match result? {
                Some(()) => cache.persisted(&heartbeat),
                None => cache.forget(&heartbeat.status),
            }
        }
        Ok(())
    }

    /// Authoritative targets for control updates, without manufacturing a watch
    /// cursor across the independently read member and instance resources.
    pub async fn serving_workers(&self) -> StateStoreResult<Vec<NodeStatus>> {
        use talon_core::worker_membership::{InstanceState, WorkerDiscovery};
        tokio::time::timeout(self.request_timeout, async {
            let registry = self.store.member_registry(&self.cluster_id).await?.value;
            let instances = self.store.instance_snapshot(&self.cluster_id).await?;
            let view = WorkerDiscovery::retained(&registry, &instances.nodes);
            let serving: std::collections::HashSet<_> = view
                .workers
                .iter()
                .filter_map(|worker| match &worker.state {
                    InstanceState::Serving { instance_id, .. } => {
                        Some((worker.member.worker_id.as_str(), instance_id.as_str()))
                    }
                    _ => None,
                })
                .collect();
            Ok(instances
                .nodes
                .into_iter()
                .filter(|status| {
                    serving.contains(&(status.node.id.0.as_str(), status.incarnation_id.as_str()))
                })
                .collect())
        })
        .await
        .map_err(|_| StateStoreError::Timeout {
            backend: self.store.backend(),
        })?
    }

    pub async fn report_instance(
        &self,
        status: NodeStatus,
        ttl: Duration,
    ) -> StateStoreResult<bool> {
        self.publish_instance(status, lease_deadline(tokio::time::Instant::now(), ttl)?)
            .await
            .map(|(_, serving)| serving)
    }

    async fn publish_instance(
        &self,
        mut status: NodeStatus,
        deadline: tokio::time::Instant,
    ) -> StateStoreResult<(WriteResult, bool)> {
        use crate::state_store::registry::{
            change, encode, invalid, permits_registration, MemberChange,
        };
        use crate::WriteDisposition;
        use talon_core::worker_membership::WorkerDiscovery;
        if status.cluster_id != self.cluster_id || status.node.role != NodeRole::Worker {
            return Err(invalid(
                self.store.backend(),
                "invalid worker instance cluster or role",
            ));
        }
        status.validate()?;
        let remaining = || deadline.saturating_duration_since(tokio::time::Instant::now());
        let budget = remaining();
        if budget.is_zero() {
            return Err(StateStoreError::InvalidLeaseTtl(Duration::ZERO));
        }
        tokio::time::timeout(self.request_timeout.min(budget), async {
            let worker_id = &status.node.id.0;
            let zone = status.labels.get(talon_core::NODE_ZONE_LABEL);
            let candidate = WorkerDiscovery::is_serving_candidate(&status);
            // Validate against a private copy before touching a lease. Register
            // rechecks retirement and zone on the current revision below.
            let mut proposed = self.store.member_registry(&self.cluster_id).await?.value;
            let new_member = proposed
                .register(worker_id, zone.map(String::as_str))
                .map_err(|detail| invalid(self.store.backend(), detail))?;
            if new_member && candidate {
                encode(&proposed, self.store.backend())?;
            }

            let ttl = remaining();
            if ttl.is_zero() {
                return Err(StateStoreError::InvalidLeaseTtl(Duration::ZERO));
            }
            let result = self.store.upsert_instance(status.clone(), ttl).await?;
            if !matches!(
                result.disposition,
                WriteDisposition::Applied | WriteDisposition::Duplicate
            ) {
                return Err(invalid(self.store.backend(), "stale instance heartbeat"));
            }
            let instances = self.store.instance_snapshot(&self.cluster_id).await?;
            // Duplicate writes only compare sequence numbers. A retry cannot
            // turn a persisted withdrawal into a ready first registration.
            if !instances
                .nodes
                .iter()
                .any(|stored| matches_heartbeat(stored, &status))
            {
                return Err(invalid(
                    self.store.backend(),
                    "instance heartbeat differs from current lease",
                ));
            }
            // An orphaned lease must not create a conflicted owner. Existing
            // members still expose conflicts and recheck retirement and zone.
            let mut serving =
                candidate && permits_registration(&self.cluster_id, &instances.nodes, &status);
            if candidate && (!new_member || serving) {
                if remaining().is_zero() {
                    return Err(StateStoreError::InvalidLeaseTtl(Duration::ZERO));
                }
                let (_, inserted) = change(
                    self.store.as_ref(),
                    &self.cluster_id,
                    MemberChange::Register(&status),
                )
                .await?;
                // An existing member bypasses the guarded write. A peer may
                // have withdrawn or replaced this lease since our snapshot.
                if serving && !inserted {
                    let current = self.store.instance_snapshot(&self.cluster_id).await?;
                    serving = permits_registration(&self.cluster_id, &current.nodes, &status);
                }
            }
            // Keep the single-node management projection current too. Routing
            // uses the persistent registry and instance leases; management APIs
            // retain their consistent node snapshot and backend revision.
            let ttl = remaining();
            if !ttl.is_zero() {
                status.ready &= serving;
                self.store.upsert_node(status, ttl).await?;
            }
            Ok((result, serving))
        })
        .await
        .map_err(|_| {
            if remaining().is_zero() {
                StateStoreError::InvalidLeaseTtl(Duration::ZERO)
            } else {
                StateStoreError::Timeout {
                    backend: self.store.backend(),
                }
            }
        })?
    }

    pub async fn worker_registry(
        &self,
    ) -> StateStoreResult<crate::state_store::registry::RegistrySnapshot> {
        tokio::time::timeout(
            self.request_timeout,
            self.store.member_registry(&self.cluster_id),
        )
        .await
        .map_err(|_| StateStoreError::Timeout {
            backend: self.store.backend(),
        })?
    }

    pub async fn update_worker_registry(
        &self,
        expected_revision: Option<&str>,
        mut value: talon_core::worker_membership::MemberRegistry,
    ) -> StateStoreResult<bool> {
        tokio::time::timeout(self.request_timeout, async {
            let current = self.store.member_registry(&self.cluster_id).await?;
            if current.revision.as_ref().map(|r| r.as_str()) != expected_revision { return Ok(false); }
            value
                .validate_retained_members(&current.value)
                .map_err(|detail| crate::state_store::registry::invalid(self.store.backend(), detail))?;
            let instances = self.store.instance_snapshot(&self.cluster_id).await?;
            value
                .validate_retirements(&instances.nodes)
                .map_err(|detail| crate::state_store::registry::invalid(self.store.backend(), detail))?;
            value.sort_members();
            let applied = self.store
                .compare_member_registry(&self.cluster_id, current.revision.as_ref(), &value, None)
                .await?;
            if applied { tracing::info!(cluster = %self.cluster_id, ?value, "administrative membership update"); }
            Ok(applied)
        }).await.map_err(|_| StateStoreError::Timeout { backend: self.store.backend() })?
    }

    /// Reconcile local membership from an authoritative store snapshot.
    ///
    /// This is what makes coordinators active-active: the node set consulted by
    /// placement is derived from shared state, not from whichever heartbeats
    /// happened to land on this process. A worker registered through any
    /// coordinator becomes visible through every coordinator once it reconciles.
    ///
    /// Every non-retired worker remains a logical placement member. Only a sole
    /// healthy, ready instance contributes a serving address; coordinator records
    /// remain management-only. On a store error the local membership is left
    /// untouched (last-good). A transient store error keeps that snapshot usable
    /// only for the configured grace; after it expires readiness fails closed.
    pub async fn reconcile_membership(
        &self,
        membership: &crate::Membership,
    ) -> StateStoreResult<()> {
        let _refresh = self.membership_refresh.lock().await;
        self.reconcile_membership_inner(membership)
            .await
            .map(|_| ())
    }

    async fn reconcile_membership_inner(
        &self,
        membership: &crate::Membership,
    ) -> StateStoreResult<Vec<NodeStatus>> {
        let result = async {
            // Refresh discovery independently of pending publication work.
            let registry = self.worker_registry().await?.value;
            let observed = Instant::now();
            let instances = tokio::time::timeout(
                self.request_timeout,
                self.store.instance_snapshot(&self.cluster_id),
            )
            .await
            .map_err(|_| StateStoreError::Timeout {
                backend: self.store.backend(),
            })??;
            let view = talon_core::worker_membership::WorkerDiscovery::retained(
                &registry,
                &instances.nodes,
            );
            self.refresh_snapshot().await?;
            self.metrics.update_worker_discovery(&view);
            self.heartbeats
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .install(&view, &instances.nodes, observed);
            let cached = view.clone();
            let workers = view
                .workers
                .into_iter()
                .map(|w| {
                    let address = match w.state {
                        talon_core::worker_membership::InstanceState::Serving {
                            address, ..
                        } => address,
                        _ => String::new(),
                    };
                    (
                        NodeInfo {
                            id: talon_core::NodeId::new(w.member.worker_id),
                            address,
                            role: NodeRole::Worker,
                        },
                        w.member.zone,
                    )
                })
                .collect();
            membership.reconcile_zoned(workers);
            *self
                .last_discovery
                .write()
                .unwrap_or_else(|e| e.into_inner()) = Some((cached, observed));
            self.record_membership_refresh();
            Ok(instances.nodes)
        }
        .await;
        if result.is_err() {
            self.record_state_store_failure();
        }
        result
    }

    /// Fetch a linearizable snapshot for the management API, updating freshness
    /// gauges and readiness. Unlike [`refresh_snapshot`](Self::refresh_snapshot)
    /// this returns the snapshot so a handler can render it.
    pub async fn snapshot_for_api(&self) -> StateStoreResult<ClusterSnapshot> {
        let started = Instant::now();
        let result =
            match tokio::time::timeout(self.request_timeout, self.store.snapshot(&self.cluster_id))
                .await
            {
                Ok(result) => result,
                Err(_) => Err(StateStoreError::Timeout {
                    backend: self.store.backend(),
                }),
            };
        self.metrics
            .record_state("snapshot", &result, started.elapsed());
        match &result {
            Ok(snapshot) => {
                self.metrics.update_snapshot(snapshot);
            }
            Err(_) => self.record_state_store_failure(),
        }
        result
    }

    /// Shared stop signal; listener owners join their accepted work.
    pub fn shutdown(&self) -> &Arc<talon_transport::shutdown::Shutdown> {
        &self.shutdown
    }

    /// Begin graceful shutdown: mark this coordinator not-live/not-ready so new
    /// authoritative reads fail closed while in-flight ones drain.
    pub fn begin_shutdown(&self) {
        self.shutdown.begin();
        self.shutting_down.store(true, Ordering::Release);
        self.ready.store(false, Ordering::Release);
    }

    /// Remove this coordinator's own lease from shared state on shutdown, so a
    /// crashed-or-draining coordinator disappears from the cluster view without
    /// waiting for lease expiry. Best-effort and deadline-bounded.
    pub async fn remove_self(&self) -> StateStoreResult<WriteResult> {
        let started = Instant::now();
        let result = match tokio::time::timeout(
            self.request_timeout,
            self.store
                .remove_node(&self.cluster_id, &self.node.id, &self.incarnation_id),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(StateStoreError::Timeout {
                backend: self.store.backend(),
            }),
        };
        self.metrics
            .record_state("upsert", &result, started.elapsed());
        result
    }

    /// Build the coordinator's own leased status record.
    pub fn status(&self) -> NodeStatus {
        let (requests_total, errors_total) = self.metrics.totals();
        NodeStatus {
            schema_version: NODE_STATUS_SCHEMA_VERSION,
            cluster_id: self.cluster_id.clone(),
            node: self.node.clone(),
            incarnation_id: self.incarnation_id.clone(),
            admin_address: Some(self.admin_address.clone()),
            build_version: env!("CARGO_PKG_VERSION").into(),
            started_at_unix_ms: self.started_at_unix_ms,
            reported_at_unix_ms: now_unix_ms().max(self.started_at_unix_ms),
            heartbeat_seq: self.sequence.fetch_add(1, Ordering::Relaxed),
            health: if self.is_ready() {
                NodeHealth::Healthy
            } else {
                NodeHealth::Degraded
            },
            ready: self.is_ready(),
            metrics: NodeMetricsSnapshot {
                requests_total,
                errors_total,
                state_snapshot_age_ms: self.metrics.snapshot_age_value.load(Ordering::Relaxed),
                ..Default::default()
            },
            labels: BTreeMap::new(),
        }
    }
}

fn lease_deadline(
    received: tokio::time::Instant,
    ttl: Duration,
) -> StateStoreResult<tokio::time::Instant> {
    received
        .checked_add(ttl)
        .ok_or(StateStoreError::InvalidLeaseTtl(ttl))
}

fn generate_incarnation_id() -> std::io::Result<String> {
    let mut bytes = [0u8; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    let mut id = String::with_capacity(32);
    for byte in bytes {
        write!(id, "{byte:02x}").expect("writing to a String cannot fail");
    }
    Ok(id)
}

#[cfg(test)]
pub(crate) fn observability() -> (Arc<CoordinatorObservability>, Arc<MemoryStateStore>) {
    observability_with_state_failure_grace(Duration::ZERO)
}

#[cfg(test)]
pub(crate) fn observability_with_state_failure_grace(
    grace: Duration,
) -> (Arc<CoordinatorObservability>, Arc<MemoryStateStore>) {
    let store = Arc::new(MemoryStateStore::new());
    let state_store: Arc<dyn ClusterStateStore> = store.clone();
    let observability = Arc::new(
        CoordinatorObservability::new(
            "cluster-a".into(),
            NodeInfo {
                id: NodeId::new("coordinator-1"),
                address: "127.0.0.1:7000".into(),
                role: NodeRole::Coordinator,
            },
            "127.0.0.1:8000".into(),
            Duration::from_millis(100),
            state_store,
        )
        .unwrap()
        .with_state_failure_grace(grace),
    );
    (observability, store)
}

#[cfg(test)]
pub(crate) fn worker_status() -> NodeStatus {
    let now = now_unix_ms();
    NodeStatus {
        schema_version: NODE_STATUS_SCHEMA_VERSION,
        cluster_id: "cluster-a".into(),
        node: NodeInfo {
            id: NodeId::new("worker-1"),
            address: "127.0.0.1:7001".into(),
            role: NodeRole::Worker,
        },
        incarnation_id: "worker-incarnation".into(),
        admin_address: Some("127.0.0.1:8001".into()),
        build_version: "test".into(),
        started_at_unix_ms: now,
        reported_at_unix_ms: now,
        heartbeat_seq: 0,
        health: NodeHealth::Healthy,
        ready: true,
        metrics: NodeMetricsSnapshot::default(),
        labels: BTreeMap::new(),
    }
}

#[cfg(test)]
mod capability_tests {
    use super::*;
    use crate::MemoryStateStore;
    use async_trait::async_trait;
    use talon_core::{NodeId, NodeRole};
    use talon_metadata::{
        BackendHealth, Capability, CapabilityRevision, CapabilitySet, InodeNumber, InodeRecord,
        MappingRevision, MetadataBackend, MetadataError, MetadataResult, NamespaceId,
        PathIndexEntry, Transaction, TransactionOutcome,
    };

    /// A store whose reachability the test controls.
    struct FlakyStore {
        ready: AtomicBool,
        stalled: Option<tokio::sync::Notify>,
    }

    #[async_trait]
    impl MetadataStore for FlakyStore {
        fn backend(&self) -> MetadataBackend {
            MetadataBackend::Memory
        }

        fn capabilities(&self) -> CapabilitySet {
            CapabilitySet::none().with(Capability::HardLinks)
        }

        async fn check_ready(&self) -> MetadataResult<BackendHealth> {
            if let Some(stalled) = &self.stalled {
                stalled.notify_one();
                return std::future::pending().await;
            }
            if self.ready.load(Ordering::Acquire) {
                Ok(BackendHealth {
                    ready: true,
                    detail: "up".to_owned(),
                })
            } else {
                Err(MetadataError::Unavailable {
                    backend: MetadataBackend::Memory,
                    detail: "simulated outage".to_owned(),
                })
            }
        }

        async fn mapping_revision(
            &self,
            _namespace: &NamespaceId,
        ) -> MetadataResult<MappingRevision> {
            Ok(MappingRevision::INITIAL)
        }

        async fn resolve_path(
            &self,
            _namespace: &NamespaceId,
            _path: &str,
        ) -> MetadataResult<Option<PathIndexEntry>> {
            Ok(None)
        }

        async fn load_inode(
            &self,
            _namespace: &NamespaceId,
            inode: InodeNumber,
        ) -> MetadataResult<InodeRecord> {
            Err(MetadataError::NotFound {
                key: format!("inode/{inode}"),
            })
        }

        async fn commit(&self, _transaction: &Transaction) -> MetadataResult<TransactionOutcome> {
            Err(MetadataError::Unavailable {
                backend: MetadataBackend::Memory,
                detail: "not used in this test".to_owned(),
            })
        }
    }

    fn observability() -> CoordinatorObservability {
        CoordinatorObservability::new(
            "c".into(),
            NodeInfo {
                id: NodeId::new("coord"),
                address: "coord:7000".into(),
                role: NodeRole::Coordinator,
            },
            "coord:8000".into(),
            Duration::from_secs(1),
            Arc::new(MemoryStateStore::new()),
        )
        .expect("observability")
        .with_capabilities(ClusterCapabilities {
            advertised: CapabilitySet::none().with(Capability::HardLinks),
            revision: CapabilityRevision::new(3),
            store_reachable: true,
        })
    }

    #[tokio::test]
    async fn reachability_tracks_the_present_not_startup() {
        // ADR 0003 §6 requires "not configured" and "configured but unreachable"
        // to be separable *during an incident* -- which is exactly when a value
        // sampled once at startup is stale.
        let store = Arc::new(FlakyStore {
            ready: AtomicBool::new(true),
            stalled: None,
        });
        let obs = observability();
        obs.check_ready().await.expect("cluster state is ready");
        obs.refresh_metadata_reachability(store.as_ref()).await;
        assert!(obs.capabilities().store_reachable);

        store.ready.store(false, Ordering::Release);
        obs.check_ready()
            .await
            .expect("cluster state is still ready");
        obs.refresh_metadata_reachability(store.as_ref()).await;
        assert!(
            !obs.capabilities().store_reachable,
            "an outage after startup must be visible"
        );

        store.ready.store(true, Ordering::Release);
        obs.check_ready().await.expect("cluster state is ready");
        obs.refresh_metadata_reachability(store.as_ref()).await;
        assert!(
            obs.capabilities().store_reachable,
            "recovery must be visible too"
        );
    }

    #[tokio::test]
    async fn a_store_outage_does_not_advance_the_capability_revision() {
        // A blip is not a reconfiguration. Advancing the revision here would
        // invalidate every client's cached capability set on every outage, and
        // would make the revision useless as a change signal.
        let store = Arc::new(FlakyStore {
            ready: AtomicBool::new(true),
            stalled: None,
        });
        let obs = observability();
        obs.check_ready().await.expect("ready");
        obs.refresh_metadata_reachability(store.as_ref()).await;
        let before = obs.capabilities().revision;

        store.ready.store(false, Ordering::Release);
        obs.check_ready().await.expect("ready");
        obs.refresh_metadata_reachability(store.as_ref()).await;

        assert_eq!(obs.capabilities().revision, before);
        assert_eq!(
            obs.capabilities().advertised,
            CapabilitySet::none().with(Capability::HardLinks),
            "an unreachable store still advertises what it offers"
        );
    }

    #[tokio::test]
    async fn a_metadata_outage_does_not_make_the_cluster_unready() {
        // §6: "TMS unavailability degrades TMS-backed features; it must not
        // affect the read path." Readiness gates the read path, so a metadata
        // outage must not turn the coordinator unready.
        let store = Arc::new(FlakyStore {
            ready: AtomicBool::new(false),
            stalled: None,
        });
        let obs = observability();
        obs.check_ready()
            .await
            .expect("a metadata outage must not fail cluster readiness");
        obs.refresh_metadata_reachability(store.as_ref()).await;
        assert!(obs.is_ready(), "the read path stays available");
        assert!(!obs.capabilities().store_reachable);
    }

    #[tokio::test(start_paused = true)]
    async fn cluster_readiness_completes_while_the_metadata_rpc_is_pending() {
        let store = Arc::new(FlakyStore {
            ready: AtomicBool::new(false),
            stalled: Some(tokio::sync::Notify::new()),
        });
        let obs = Arc::new(observability());
        let monitor = tokio::spawn({
            let obs = obs.clone();
            let store = store.clone();
            async move { obs.refresh_metadata_reachability(store.as_ref()).await }
        });
        store.stalled.as_ref().unwrap().notified().await;

        let started = tokio::time::Instant::now();
        obs.check_ready().await.unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert!(obs.is_ready());
        assert!(!monitor.is_finished());
        monitor.await.unwrap();
        assert!(!obs.capabilities().store_reachable);
    }

    #[tokio::test]
    async fn a_cluster_without_a_metadata_store_stays_reachable() {
        // An empty capability set is always serviceable: there is nothing that
        // could be down, so reporting it unreachable would invent an outage.
        let obs = CoordinatorObservability::new(
            "c".into(),
            NodeInfo {
                id: NodeId::new("coord"),
                address: "coord:7000".into(),
                role: NodeRole::Coordinator,
            },
            "coord:8000".into(),
            Duration::from_secs(1),
            Arc::new(MemoryStateStore::new()),
        )
        .expect("observability");
        obs.check_ready().await.expect("ready");
        assert!(obs.capabilities().store_reachable);
        assert!(obs.capabilities().advertised.is_empty());
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use talon_core::NodeId;

    use super::*;

    #[tokio::test]
    async fn warm_heartbeats_and_discovery_do_not_access_the_backend() {
        let (obs, store) = observability_with_state_failure_grace(Duration::from_secs(15));
        let membership = crate::Membership::new();
        let ttl = Duration::from_secs(30);
        let mut status = worker_status();
        assert_eq!(
            obs.receive_instance(status.clone(), ttl, &membership)
                .await
                .unwrap(),
            (true, true)
        );
        let before = store.instance_snapshot("cluster-a").await.unwrap();
        // Any attempted backend access now fails. Warm requests must succeed
        // entirely in memory, without swallowing an I/O error or marking the
        // coordinator degraded.
        store.set_available(false);
        for seq in 1..=100 {
            status.heartbeat_seq = seq;
            status.metrics.block_count = seq;
            assert_eq!(
                obs.receive_instance(status.clone(), ttl, &membership)
                    .await
                    .unwrap(),
                (true, false)
            );
            assert_eq!(obs.membership_for_query().await.unwrap().workers.len(), 1);
        }
        assert!(!obs.state_store_degraded.load(Ordering::Acquire));
        status.heartbeat_seq -= 1;
        assert!(obs
            .receive_instance(status.clone(), ttl, &membership)
            .await
            .is_err());
        store.set_available(true);
        assert_eq!(
            store.instance_snapshot("cluster-a").await.unwrap().nodes,
            before.nodes
        );
    }

    #[tokio::test]
    async fn periodic_publication_coalesces_reports_and_reaches_other_coordinators() {
        let (obs, store) = observability_with_state_failure_grace(Duration::from_secs(15));
        let membership = crate::Membership::new();
        let ttl = Duration::from_secs(30);
        let mut status = worker_status();
        obs.receive_instance(status.clone(), ttl, &membership)
            .await
            .unwrap();
        // Make the last publication due without sleeping or changing the
        // backend clock; receipt of new heartbeats remains current.
        obs.heartbeats.lock().unwrap().admit(
            status.clone(),
            ttl,
            Instant::now() - Duration::from_secs(11),
            true,
        );
        for seq in 1..=100 {
            status.heartbeat_seq = seq;
            status.metrics.block_count = seq;
            assert_eq!(
                obs.receive_instance(status.clone(), ttl, &membership)
                    .await
                    .unwrap(),
                (true, false)
            );
        }
        assert_eq!(
            store.instance_snapshot("cluster-a").await.unwrap().nodes[0].heartbeat_seq,
            0
        );
        obs.publish_buffered_instances().await.unwrap();
        obs.reconcile_membership(&membership).await.unwrap();
        let published = store.instance_snapshot("cluster-a").await.unwrap();
        assert_eq!(published.nodes[0].heartbeat_seq, 100);
        assert_eq!(
            store.snapshot("cluster-a").await.unwrap().nodes[0]
                .metrics
                .block_count,
            100
        );
        obs.publish_buffered_instances().await.unwrap();
        obs.reconcile_membership(&membership).await.unwrap();
        assert_eq!(
            store.instance_snapshot("cluster-a").await.unwrap().revision,
            published.revision,
            "a reconcile with no new report must not renew a lease"
        );

        let peer = peer(store.clone());
        peer.reconcile_membership(&crate::Membership::new())
            .await
            .unwrap();
        assert_eq!(
            peer.membership_for_query().await.unwrap().workers,
            obs.membership_for_query().await.unwrap().workers
        );
        // A Service can route the next heartbeat to a different replica. Its
        // shared observation must already warm the instance fast path.
        store.set_available(false);
        status.heartbeat_seq += 1;
        assert_eq!(
            peer.receive_instance(status, ttl, &crate::Membership::new())
                .await
                .unwrap(),
            (true, false)
        );
    }

    #[tokio::test]
    async fn admission_queue_wait_is_part_of_the_request_deadline() {
        let (obs, store) = observability();
        let _blocked = obs.membership_refresh.lock().await;
        let error = obs
            .receive_instance(
                worker_status(),
                Duration::from_secs(30),
                &crate::Membership::new(),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, StateStoreError::Timeout { .. }));
        assert!(store
            .instance_snapshot("cluster-a")
            .await
            .unwrap()
            .nodes
            .is_empty());
    }

    #[tokio::test]
    async fn cached_queries_do_not_refresh_observation_age() {
        let (obs, store) = observability_with_state_failure_grace(Duration::from_secs(15));
        let membership = crate::Membership::new();
        obs.receive_instance(worker_status(), Duration::from_secs(30), &membership)
            .await
            .unwrap();
        obs.last_discovery.write().unwrap().as_mut().unwrap().1 -= Duration::from_secs(16);
        assert!(
            !obs.is_ready(),
            "a stalled refresh task must expire even without a reported backend error"
        );
        assert!(obs.membership_for_query().await.is_err());
        obs.check_ready().await.unwrap();
        assert!(
            obs.membership_for_query().await.is_err(),
            "health probes cannot refresh discovery"
        );
        store.set_available(false);
        let mut status = worker_status();
        status.heartbeat_seq += 1;
        assert!(obs
            .receive_instance(status, Duration::from_secs(30), &membership)
            .await
            .is_err());
        store.set_available(true);
        obs.reconcile_membership(&membership).await.unwrap();
        assert!(obs.membership_for_query().await.is_ok());
    }

    #[tokio::test]
    async fn state_changes_require_publication_and_invalidate_cached_grants() {
        let (obs, store) = observability_with_state_failure_grace(Duration::from_secs(15));
        let membership = crate::Membership::new();
        let ttl = Duration::from_secs(30);
        let mut first = worker_status();
        obs.receive_instance(first.clone(), ttl, &membership)
            .await
            .unwrap();
        let mut second = first.clone();
        second.incarnation_id = "second".into();
        assert_eq!(
            obs.receive_instance(second.clone(), ttl, &membership)
                .await
                .unwrap(),
            (false, true)
        );
        first.heartbeat_seq += 1;
        assert_eq!(
            obs.receive_instance(first.clone(), ttl, &membership)
                .await
                .unwrap(),
            (false, false)
        );
        second.heartbeat_seq += 1;
        second.ready = false;
        assert_eq!(
            obs.receive_instance(second, ttl, &membership)
                .await
                .unwrap(),
            (false, true)
        );
        first.heartbeat_seq += 1;
        assert_eq!(
            obs.receive_instance(first.clone(), ttl, &membership)
                .await
                .unwrap(),
            (true, false)
        );
        first.heartbeat_seq += 1;
        first.node.address = "127.0.0.1:9001".into();
        store.set_available(false);
        assert!(
            obs.receive_instance(first, ttl, &membership).await.is_err(),
            "a cached grant must never approve an unconfirmed address"
        );
    }

    fn peer(store: Arc<MemoryStateStore>) -> CoordinatorObservability {
        CoordinatorObservability::new(
            "cluster-a".into(),
            NodeInfo {
                id: NodeId::new("coordinator-2"),
                address: "127.0.0.1:7002".into(),
                role: NodeRole::Coordinator,
            },
            "127.0.0.1:8002".into(),
            Duration::from_secs(1),
            store,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn orphaned_lease_delays_registration() {
        crate::observability::assert_orphaned_lease_delays_registration(
            &crate::state_store::memory_harness(),
            "contract",
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_registry_read_cannot_recreate_an_expired_withdrawal() {
        use crate::state_store::testkit::StoreContractHarness;
        let harness = crate::state_store::memory_harness();
        let store = &harness.store;
        let a = peer(store.clone());
        let b = peer(store.clone());
        a.check_ready().await.unwrap();
        let ttl = harness.lease_ttl();
        let mut status = worker_status();
        let membership = crate::Membership::new();
        let (captured, resume) = store.pause_next_registry_read();
        let receiving = a.receive_instance(status.clone(), ttl, &membership);
        let withdraw = async {
            captured.await.unwrap();
            status.ready = false;
            status.heartbeat_seq += 1;
            assert!(!b.report_instance(status.clone(), ttl).await.unwrap());
            assert_eq!(
                store.instance_snapshot("cluster-a").await.unwrap().nodes,
                [status]
            );
            harness.elapse(ttl).await;
            tokio::time::advance(ttl).await;
            resume.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(receiving, withdraw);
        assert!(matches!(
            result,
            Err(StateStoreError::InvalidLeaseTtl(Duration::ZERO))
        ));
        assert!(store
            .instance_snapshot("cluster-a")
            .await
            .unwrap()
            .nodes
            .is_empty());
        assert!(a.worker_registry().await.unwrap().value.members.is_empty());
        assert!(a.is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn instance_and_projection_expire_at_the_receipt_deadline() {
        use crate::state_store::testkit::StoreContractHarness;
        let harness = crate::state_store::memory_harness();
        let store = &harness.store;
        let obs = peer(store.clone());
        let ttl = harness.lease_ttl();
        let (reading, resume_read) = store.pause_next_registry_read();
        let (snapshot, resume_snapshot) = store.pause_next_instance_snapshot();
        let report = obs.report_instance(worker_status(), ttl);
        let delay = async {
            for (paused, resume) in [(reading, resume_read), (snapshot, resume_snapshot)] {
                paused.await.unwrap();
                harness.elapse(ttl / 4).await;
                tokio::time::advance(ttl / 4).await;
                resume.send(()).unwrap();
            }
        };
        let (result, ()) = tokio::join!(report, delay);
        assert!(result.unwrap());
        assert_eq!(store.snapshot("cluster-a").await.unwrap().nodes.len(), 1);
        harness.elapse(ttl / 2).await;
        assert!(store
            .instance_snapshot("cluster-a")
            .await
            .unwrap()
            .nodes
            .is_empty());
        assert!(store.snapshot("cluster-a").await.unwrap().nodes.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn expired_snapshot_cannot_register_even_if_the_backend_lease_is_live() {
        let harness = crate::state_store::memory_harness();
        let store = &harness.store;
        let obs = peer(store.clone());
        let ttl = Duration::from_millis(50);
        let (captured, resume) = store.pause_next_instance_snapshot();
        let report = obs.report_instance(worker_status(), ttl);
        let delay = async {
            captured.await.unwrap();
            tokio::time::advance(ttl).await;
            resume.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(report, delay);
        assert!(matches!(
            result,
            Err(StateStoreError::InvalidLeaseTtl(Duration::ZERO))
        ));
        assert!(obs.worker_registry().await.unwrap().revision.is_none());
        assert!(store.snapshot("cluster-a").await.unwrap().nodes.is_empty());
    }

    #[tokio::test]
    async fn report_rechecks_the_lease_when_a_peer_registered_a_replacement() {
        let (a, store) = observability();
        let b = peer(store.clone());
        let ttl = Duration::from_secs(30);
        let mut status = worker_status();
        let (captured, resume) = store.pause_next_instance_snapshot();
        let reporting = a.report_instance(status.clone(), ttl);
        let replace = async {
            captured.await.unwrap();
            status.ready = false;
            status.heartbeat_seq += 1;
            assert!(!b.report_instance(status.clone(), ttl).await.unwrap());
            let mut replacement = status.clone();
            replacement.incarnation_id = "replacement".into();
            replacement.started_at_unix_ms += 1;
            replacement.reported_at_unix_ms += 1;
            replacement.ready = true;
            assert!(b.report_instance(replacement.clone(), ttl).await.unwrap());
            resume.send(()).unwrap();
            replacement
        };
        let (result, replacement) = tokio::join!(reporting, replace);
        assert!(!result.unwrap());
        assert_eq!(
            store.snapshot("cluster-a").await.unwrap().nodes,
            [replacement]
        );
    }

    #[tokio::test]
    async fn withdrawal_after_snapshot_aborts_first_registration() {
        let (a, store) = observability();
        a.check_ready().await.unwrap();
        let b = peer(store.clone());
        let ttl = Duration::from_secs(30);
        let mut status = worker_status();
        let (captured, resume) = store.pause_next_instance_snapshot();
        let membership = crate::Membership::new();
        let registering = a.receive_instance(status.clone(), ttl, &membership);
        let withdraw = async {
            captured.await.unwrap();
            status.heartbeat_seq += 1;
            status.ready = false;
            assert_eq!(
                b.receive_instance(status.clone(), ttl, &crate::Membership::new())
                    .await
                    .unwrap(),
                (false, true)
            );
            assert!(b.membership_for_query().await.unwrap().workers.is_empty());
            resume.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(registering, withdraw);
        assert!(
            matches!(result, Err(StateStoreError::InvalidRegistry { detail, .. })
            if detail == "registration lease changed, expired or conflicted")
        );
        assert!(a.is_ready());
        let registry = a.worker_registry().await.unwrap();
        assert!(registry.revision.is_none());
        assert!(registry.value.members.is_empty());
        assert_eq!(
            store.instance_snapshot("cluster-a").await.unwrap().nodes,
            [status]
        );
        assert!(a.worker_discovery().await.unwrap().workers.is_empty());
    }

    #[tokio::test]
    async fn superseded_heartbeat_cannot_take_a_newer_serving_grant() {
        for ready in [false, true] {
            let (a, store) = observability();
            let b = peer(store.clone());
            let membership = crate::Membership::new();
            let ttl = Duration::from_secs(30);
            let mut older = worker_status();
            older.ready = ready;
            let mut newer = older.clone();
            newer.ready = true;
            newer.heartbeat_seq += 1;
            let (captured, resume) = store.pause_next_instance_snapshot();
            let receiving = a.receive_instance(older.clone(), ttl, &membership);
            let publish_newer = async {
                captured.await.unwrap();
                assert_eq!(
                    b.receive_instance(newer.clone(), ttl, &crate::Membership::new())
                        .await
                        .unwrap(),
                    (true, true)
                );
                resume.send(()).unwrap();
            };
            let (result, ()) = tokio::join!(receiving, publish_newer);
            assert_eq!(result.unwrap(), (false, true));
            assert!(a.heartbeats.lock().unwrap().is_stale(&older));
            assert_eq!(
                a.receive_instance(newer.clone(), ttl, &membership)
                    .await
                    .unwrap(),
                (true, false)
            );
            newer.heartbeat_seq += 1;
            newer.ready = false;
            assert_eq!(
                a.receive_instance(newer, ttl, &membership).await.unwrap(),
                (false, true)
            );
        }
    }

    #[tokio::test]
    async fn administrative_retirement_requires_withdrawal_and_blocks_reentry() {
        let (obs, store) = observability();
        let ttl = Duration::from_secs(30);
        let mut status = worker_status();
        assert!(obs.report_instance(status.clone(), ttl).await.unwrap());
        let mut registry = obs.worker_registry().await.unwrap();
        let revision = registry.revision.as_ref().map(|r| r.as_str());
        registry.value.members[0].retired = true;
        assert!(obs
            .update_worker_registry(revision, registry.value.clone())
            .await
            .is_err());
        status.heartbeat_seq += 1;
        status.ready = false;
        assert!(!obs.report_instance(status.clone(), ttl).await.unwrap());
        assert!(obs
            .update_worker_registry(revision, registry.value)
            .await
            .unwrap());
        let withdrawn = store.instance_snapshot("cluster-a").await.unwrap();
        status.heartbeat_seq += 1;
        status.ready = true;
        assert!(obs.report_instance(status, ttl).await.is_err());
        assert_eq!(
            store.instance_snapshot("cluster-a").await.unwrap().revision,
            withdrawn.revision
        );
        assert!(obs.worker_discovery().await.unwrap().workers.is_empty());
    }

    #[tokio::test]
    async fn registration_requires_a_matching_persisted_lease() {
        use crate::WriteDisposition;
        let (obs, store) = observability();
        let ttl = Duration::from_secs(30);
        let mut status = worker_status();
        status.heartbeat_seq = 2;
        status.ready = false;
        assert_eq!(
            obs.upsert_status(status.clone(), ttl)
                .await
                .unwrap()
                .disposition,
            WriteDisposition::Applied
        );
        assert_eq!(
            store.instance_snapshot("cluster-a").await.unwrap().nodes,
            [status.clone()]
        );
        assert!(obs
            .worker_registry()
            .await
            .unwrap()
            .value
            .members
            .is_empty());

        // Neither an older ready report nor a changed same-sequence payload
        // may add an owner when the store has kept the unready lease.
        status.ready = true;
        for seq in [1, 2] {
            status.heartbeat_seq = seq;
            assert!(obs.upsert_status(status.clone(), ttl).await.is_err());
            assert!(obs
                .worker_registry()
                .await
                .unwrap()
                .value
                .members
                .is_empty());
        }

        // Simulate a retry after the lease committed but registration failed.
        status.heartbeat_seq += 1;
        store.upsert_instance(status.clone(), ttl).await.unwrap();
        assert!(obs.worker_discovery().await.unwrap().workers.is_empty());
        assert_eq!(
            obs.upsert_status(status.clone(), ttl)
                .await
                .unwrap()
                .disposition,
            WriteDisposition::Duplicate
        );
        assert_eq!(obs.serving_workers().await.unwrap(), [status]);
    }

    #[tokio::test]
    async fn registry_rejections_do_not_publish_leases_or_serve_old_zones() {
        use crate::state_store::registry::{change, MemberChange};
        use talon_core::worker_membership::{InstanceState, WorkerMember};
        let (obs, store) = observability();
        let ttl = Duration::from_secs(30);
        let mut status = worker_status();
        // The lease can win the first write while an admin wins the registry
        // CAS. Discovery must exclude it even before its TTL expires.
        store.upsert_instance(status.clone(), ttl).await.unwrap();
        let original = store.instance_snapshot("cluster-a").await.unwrap();
        for retired in [false, true] {
            change(
                store.as_ref(),
                "cluster-a",
                MemberChange::SetMember(WorkerMember {
                    worker_id: status.node.id.0.clone(),
                    zone: (!retired).then(|| "another-zone".into()),
                    retired,
                }),
            )
            .await
            .unwrap();
            status.heartbeat_seq += 1;
            assert!(obs.report_instance(status.clone(), ttl).await.is_err());
            assert_eq!(
                store.instance_snapshot("cluster-a").await.unwrap().revision,
                original.revision
            );
            assert!(store.snapshot("cluster-a").await.unwrap().nodes.is_empty());
            let view = obs.worker_discovery().await.unwrap();
            if retired {
                assert!(view.workers.is_empty());
            } else {
                assert_eq!(view.workers[0].state, InstanceState::Offline);
            }
            assert!(obs.serving_workers().await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn reconcile_retains_unavailable_owners_without_serving_addresses() {
        use crate::Membership;
        let (observability, _store) = observability();
        observability.check_ready().await.unwrap();

        // A healthy+ready worker, an unhealthy worker, and a not-ready worker.
        let healthy = worker_status();
        let mut unhealthy = worker_status();
        unhealthy.node.id = NodeId::new("worker-unhealthy");
        unhealthy.incarnation_id = "inc-unhealthy".into();
        let mut not_ready = worker_status();
        not_ready.node.id = NodeId::new("worker-not-ready");
        not_ready.incarnation_id = "inc-not-ready".into();

        for status in [healthy, unhealthy.clone(), not_ready.clone()] {
            observability
                .upsert_status(status, Duration::from_secs(30))
                .await
                .unwrap();
        }
        unhealthy.health = NodeHealth::Unhealthy;
        not_ready.ready = false;
        for mut status in [unhealthy, not_ready] {
            status.heartbeat_seq += 1;
            observability
                .upsert_status(status, Duration::from_secs(30))
                .await
                .unwrap();
        }

        let membership = Membership::new();
        observability
            .reconcile_membership(&membership)
            .await
            .unwrap();

        // All logical owners remain; only the healthy, ready instance is dialable.
        let mut nodes = membership.snapshot();
        nodes.sort_by(|a, b| a.id.0.cmp(&b.id.0));
        assert_eq!(nodes.len(), 3);
        assert_eq!(nodes[0].id.0, "worker-1");
        assert!(!nodes[0].address.is_empty());
        assert!(nodes[1..].iter().all(|node| node.address.is_empty()));
    }

    #[tokio::test]
    async fn readiness_and_status_use_shared_state() {
        let (observability, store) = observability();
        observability.check_ready().await.unwrap();
        assert!(observability.is_ready());

        let status = observability.status();
        status.validate().unwrap();
        assert!(status.ready);
        observability
            .upsert_status(status, Duration::from_secs(30))
            .await
            .unwrap();
        observability
            .upsert_status(worker_status(), Duration::from_secs(30))
            .await
            .unwrap();
        observability.refresh_snapshot().await.unwrap();

        let rendered = observability.metrics.render();
        assert!(rendered
            .contains("talon_coordinator_live_nodes{health=\"healthy\",role=\"coordinator\"} 1"));
        assert!(
            rendered.contains("talon_coordinator_live_nodes{health=\"healthy\",role=\"worker\"} 1")
        );

        store.set_available(false);
        assert!(observability.check_ready().await.is_err());
        assert!(!observability.is_ready());
        assert!(observability.metrics.render().contains(
            "talon_coordinator_state_store_errors_total{kind=\"unavailable\",operation=\"readiness\"} 1"
        ));
    }

    #[tokio::test]
    async fn transient_store_failure_uses_bounded_last_good_membership() {
        use crate::Membership;

        let grace = Duration::from_millis(100);
        let (observability, store) = observability_with_state_failure_grace(grace);
        observability.check_ready().await.unwrap();
        let mut worker = worker_status();
        observability
            .upsert_status(worker.clone(), Duration::from_secs(30))
            .await
            .unwrap();
        let membership = Membership::new();
        observability
            .reconcile_membership(&membership)
            .await
            .unwrap();
        assert!(observability.is_ready());

        store.set_available(false);
        assert!(observability
            .reconcile_membership(&membership)
            .await
            .is_err());
        assert!(
            observability.is_ready(),
            "one failed refresh must retain a recent last-good membership"
        );

        tokio::time::sleep(grace + Duration::from_millis(50)).await;
        assert!(
            !observability.is_ready(),
            "last-good membership must fail closed after its grace expires"
        );

        store.set_available(true);
        observability.check_ready().await.unwrap();
        assert!(
            !observability.is_ready(),
            "a health probe cannot make stale local membership authoritative"
        );
        observability.snapshot_for_api().await.unwrap();
        worker.heartbeat_seq += 1;
        observability
            .upsert_status(worker, Duration::from_secs(30))
            .await
            .unwrap();
        assert!(
            !observability.is_ready(),
            "other successful operations must not renew membership"
        );
        observability
            .reconcile_membership(&membership)
            .await
            .unwrap();
        assert!(observability.is_ready());
        observability.begin_shutdown();
        assert!(
            !observability.is_ready(),
            "grace must never override shutdown"
        );
    }

    #[tokio::test]
    async fn no_installed_membership_means_no_failure_grace() {
        let (observability, store) =
            observability_with_state_failure_grace(Duration::from_secs(15));
        observability.check_ready().await.unwrap();
        store.set_available(false);
        assert!(observability.check_ready().await.is_err());
        assert!(!observability.is_ready());
    }
}
