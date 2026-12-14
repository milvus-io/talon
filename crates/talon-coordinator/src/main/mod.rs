//! Talon coordinator control and administration servers.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use clap::Parser;
use talon_coordinator::{
    ClusterStateStore, CoordinatorConfig, CoordinatorConfigPatch, CoordinatorObservability,
    Membership, MemoryStateStore, PlacementService, RendezvousPlacement, StateBackend,
};
use talon_core::{
    NodeHealth, NodeInfo, NodeRole, ObjectNamespace, ObjectNamespacePolicy, WorkloadIdentity,
    WorkloadRole,
};
use talon_metadata::{
    ClusterCapabilities, MappingRevision, MetadataStore, NamespaceId as MetadataNamespaceId,
};
use talon_transport::control_tls::ControlTlsChannel;
use talon_transport::{codec, ControlMessage, FrameHeader};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

/// Upper bound on concurrent control-plane connections (issue #111). Beyond
/// this, new peers wait for an in-flight connection to finish.
const MAX_CONTROL_CONNECTIONS: usize = 1024;

const CONTROL_TLS_RELOAD_INTERVAL: Duration = Duration::from_secs(5);
const CONTROL_OPERATION_TIMEOUT: Duration = Duration::from_secs(3);

tokio::task_local! {
    // Bounded to one incoming request, including all serial metadata proxy attempts.
    static REQUEST_NAMESPACE: talon_core::NamespaceId;
}

mod control;
mod proxy;
mod revisions;
#[cfg(test)]
mod tests;
mod zone_affinity;

use control::{handle_conn, serve_worker_control, ControlAccess};
use proxy::{
    WorkerProxyPool, MAX_CONCURRENT_WORKER_PROXY_REQUESTS, MAX_IDLE_WORKER_PROXY_CONNECTIONS,
    WORKER_PROXY_IDLE_TTL,
};
use revisions::spawn_revision_propagation;
use zone_affinity::ZoneAffinity;

#[derive(Debug, Parser)]
#[command(name = "talon-coordinator", version, about)]
struct Args {
    /// Path to a TOML configuration file.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Control-plane bind address.
    #[arg(long)]
    listen: Option<String>,
    /// Dedicated worker-service mTLS bind address.
    #[arg(long)]
    control_listen: Option<String>,
    /// Administration HTTP bind address.
    #[arg(long)]
    admin_listen: Option<String>,
    /// Administration address advertised in coordinator status.
    #[arg(long)]
    admin_advertise: Option<String>,
    /// Logical cluster identity.
    #[arg(long)]
    cluster_id: Option<String>,
    /// Stable coordinator node identity.
    #[arg(long)]
    node_id: Option<String>,
    /// Shared-state backend.
    #[arg(long, value_enum)]
    state_backend: Option<StateBackend>,
    /// Enable active-active coordinator mode.
    #[arg(long)]
    ha_enabled: Option<bool>,
    /// Expected coordinator replica count.
    #[arg(long)]
    coordinator_replicas: Option<u16>,
    /// Node heartbeat interval in milliseconds.
    #[arg(long)]
    heartbeat_interval_ms: Option<u64>,
    /// Node unhealthy threshold and last-good membership grace in milliseconds.
    #[arg(long)]
    unhealthy_after_ms: Option<u64>,
    /// Node lease TTL in milliseconds.
    #[arg(long)]
    lease_ttl_ms: Option<u64>,
    /// Shared-state request timeout in milliseconds.
    #[arg(long)]
    request_timeout_ms: Option<u64>,
}

impl Args {
    // With neither `etcd` nor `kubernetes` enabled, every remaining field is
    // listed explicitly below and the struct update becomes a no-op that clippy
    // rejects under -D warnings. It is still required when either feature is
    // on, so it cannot simply be deleted -- hence the allow rather than a fix.
    #[allow(clippy::needless_update)]
    fn into_patch(self) -> CoordinatorConfigPatch {
        CoordinatorConfigPatch {
            listen: self.listen,
            control_listen: self.control_listen,
            admin_listen: self.admin_listen,
            admin_advertise: self.admin_advertise,
            cluster_id: self.cluster_id,
            node_id: self.node_id,
            state_backend: self.state_backend,
            ha_enabled: self.ha_enabled,
            coordinator_replicas: self.coordinator_replicas,
            heartbeat_interval_ms: self.heartbeat_interval_ms,
            unhealthy_after_ms: self.unhealthy_after_ms,
            lease_ttl_ms: self.lease_ttl_ms,
            request_timeout_ms: self.request_timeout_ms,
            // Backend blocks come from the config file / environment, not CLI
            // flags. Feature-gated fields default to None here.
            ..Default::default()
        }
    }
}

/// Configured capabilities are visible while the metadata connection is being established.
fn configured_capabilities(config: &CoordinatorConfig) -> ClusterCapabilities {
    #[cfg(feature = "etcd")]
    if config.metadata.is_some() {
        return ClusterCapabilities {
            advertised: talon_metadata::CapabilitySet::none()
                .with(talon_metadata::Capability::HardLinks),
            revision: talon_metadata::CapabilityRevision::new(1),
            store_reachable: false,
        };
    }
    let _ = config;
    ClusterCapabilities::none()
}

type MetadataHandle = Arc<OnceLock<Arc<dyn MetadataStore>>>;

fn spawn_metadata_monitor(
    config: &CoordinatorConfig,
    observability: Arc<CoordinatorObservability>,
    handle: MetadataHandle,
) -> Option<tokio::task::JoinHandle<()>> {
    #[cfg(feature = "etcd")]
    if let Some(metadata) = &config.metadata {
        let metadata = talon_metadata::EtcdMetadataConfig {
            endpoints: metadata.endpoints.clone(),
            prefix: metadata.prefix.clone(),
        };
        let interval = Duration::from_millis(config.state.heartbeat_interval_ms);
        let timeout = Duration::from_millis(config.state.request_timeout_ms);
        return Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                if handle.get().is_none() {
                    match tokio::time::timeout(
                        timeout,
                        talon_metadata::EtcdMetadataStore::connect(&metadata),
                    )
                    .await
                    {
                        Ok(Ok(store)) => {
                            let _ = handle.set(Arc::new(store));
                        }
                        Ok(Err(error)) => tracing::warn!(%error, "metadata connection failed"),
                        Err(_) => tracing::warn!("metadata connection timed out"),
                    }
                }
                if let Some(store) = handle.get() {
                    observability
                        .refresh_metadata_reachability(store.as_ref())
                        .await;
                }
            }
        }));
    }
    let _ = (config, observability, handle);
    None
}

struct Coordinator {
    service: PlacementService<RendezvousPlacement>,
    observability: Arc<CoordinatorObservability>,
    lease_ttl: Duration,
    worker_proxy_pool: WorkerProxyPool,
    worker_proxy_slots: Semaphore,
    zone_affinity: ZoneAffinity,
}

impl Coordinator {
    fn new(
        observability: Arc<CoordinatorObservability>,
        lease_ttl: Duration,
        zone_affinity: ZoneAffinity,
    ) -> Arc<Self> {
        Self::with_proxy_limits(
            observability,
            lease_ttl,
            MAX_CONCURRENT_WORKER_PROXY_REQUESTS,
            MAX_IDLE_WORKER_PROXY_CONNECTIONS,
            WORKER_PROXY_IDLE_TTL,
            zone_affinity,
        )
    }

    fn with_proxy_limits(
        observability: Arc<CoordinatorObservability>,
        lease_ttl: Duration,
        max_concurrent: usize,
        max_idle: usize,
        idle_ttl: Duration,
        zone_affinity: ZoneAffinity,
    ) -> Arc<Self> {
        Arc::new(Self {
            service: PlacementService::new(Membership::new(), RendezvousPlacement),
            observability,
            lease_ttl,
            worker_proxy_pool: WorkerProxyPool::new(max_idle, idle_ttl),
            worker_proxy_slots: Semaphore::new(max_concurrent.max(1)),
            zone_affinity,
        })
    }
    async fn dispatch(&self, message: ControlMessage) -> ControlMessage {
        if self.observability.shutdown().is_stopped() {
            return ControlMessage::ControlFailure {
                code: talon_transport::DataErrorCode::Unavailable,
                message: "coordinator draining".into(),
            };
        }
        match message {
            ControlMessage::NodeStatusHeartbeat { status } => {
                let result: talon_coordinator::StateStoreResult<bool> = async {
                    let (serving, published) = self
                        .observability
                        .receive_instance(*status, self.lease_ttl, self.service.membership())
                        .await?;
                    // The acknowledgement can make the worker ready immediately.
                    // Publish routing and proxy membership before sending it, including
                    // withdrawals and conflicts, without waiting for the periodic tick.
                    if published {
                        self.refresh_worker_proxy_membership();
                    }
                    Ok(serving)
                }
                .await;
                self.observability
                    .metrics()
                    .record_heartbeat(result.is_ok());
                match result {
                    Ok(serving) => ControlMessage::NodeStatusAck {
                        accepted: true,
                        serving,
                        detail: None,
                    },
                    Err(e) => ControlMessage::NodeStatusAck {
                        accepted: false,
                        serving: false,
                        detail: Some(e.to_string()),
                    },
                }
            }
            lookup @ ControlMessage::PlacementLookup { .. } => {
                // Fail closed: without a fresh authoritative snapshot we must not
                // answer placement from possibly-stale local membership (#73).
                if !self.observability.is_ready() {
                    return ControlMessage::Ack {
                        ok: false,
                        detail: Some("coordinator not ready: shared state unavailable".into()),
                    };
                }
                self.service.handle(lookup)
            }
            ControlMessage::MembershipQuery {} => {
                match self.observability.membership_for_query().await {
                    Ok(view) => ControlMessage::MembershipList { view },
                    Err(error) => ControlMessage::ControlFailure {
                        code: state_error_code(&error),
                        message: error.to_string(),
                    },
                }
            }
            listing @ ControlMessage::ListObjects { .. } => self.proxy_to_worker(listing).await,
            stat @ ControlMessage::StatObject { .. } => self.proxy_to_worker(stat).await,
            other => ControlMessage::Ack {
                ok: false,
                detail: Some(format!("unexpected control message: {other:?}")),
            },
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    #[cfg(feature = "telemetry")]
    let _telemetry = talon_telemetry::export::init("talon-coordinator")
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;
    #[cfg(not(feature = "telemetry"))]
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    #[cfg(not(feature = "telemetry"))]
    talon_telemetry::Config::from_env()
        .and_then(talon_telemetry::configure)
        .map_err(std::io::Error::other)?;
    let result = run().await;
    #[cfg(feature = "telemetry")]
    let _ = tokio::task::spawn_blocking(move || _telemetry.shutdown()).await;
    result
}

async fn run() -> anyhow::Result<()> {
    let args = Args::parse();
    let file = match &args.config {
        Some(path) => CoordinatorConfigPatch::from_file(path)?,
        None => CoordinatorConfigPatch::default(),
    };
    let config =
        CoordinatorConfig::resolve(file, CoordinatorConfigPatch::from_env()?, args.into_patch())?;

    tracing::info!(
        listen = %config.listen,
        admin_listen = %config.admin_listen,
        admin_advertise = %config.admin_advertise,
        cluster_id = %config.cluster_id,
        node_id = %config.node_id,
        state_backend = %config.state.backend,
        "starting talon-coordinator"
    );

    let store: Arc<dyn ClusterStateStore> = build_store(&config).await?;
    let node = NodeInfo {
        id: talon_core::NodeId::new(config.node_id.clone()),
        address: config.listen.clone(),
        role: NodeRole::Coordinator,
    };
    let observability = CoordinatorObservability::new(
        config.cluster_id.clone(),
        node,
        config.admin_advertise.clone(),
        Duration::from_millis(config.state.request_timeout_ms),
        store,
    )?
    .with_state_failure_grace(Duration::from_millis(config.state.unhealthy_after_ms))
    .with_capabilities(configured_capabilities(&config));
    let observability = Arc::new(observability);
    observability.check_ready().await?;
    let state = Coordinator::new(
        Arc::clone(&observability),
        Duration::from_millis(config.state.lease_ttl_ms),
        ZoneAffinity::new(config.zone_affinity),
    );
    let mut zone_watches = state.zone_affinity.spawn_watches();

    observability.set_listeners_ready(false);
    // Install authoritative membership before opening listeners. A health
    // probe alone cannot establish the placement view used during a failure.
    observability
        .reconcile_membership(state.service.membership())
        .await?;
    state.refresh_worker_proxy_membership();

    // Management security (#85): auth mode from the environment. A bearer token
    // in TALON_COORDINATOR_AUTH_TOKEN enables authentication on /api/v1 and the
    // UI; health/metrics stay public. TLS is reverse-proxy terminated.
    let security = Arc::new(build_security_config()?);
    if security.auth_enabled() {
        tracing::info!("management authentication: bearer token enabled");
    } else {
        tracing::warn!(
            "management authentication is DISABLED; protect /api/v1 and the UI \
             behind a trusted proxy or set TALON_COORDINATOR_AUTH_TOKEN"
        );
    }

    let admin_listener = TcpListener::bind(&config.admin_listen).await?;
    let admin_state = Arc::clone(&observability);
    let admin_security = Arc::clone(&security);
    let admin_server = tokio::spawn(async move {
        if let Err(error) = talon_coordinator::observability::serve_admin_secured(
            admin_listener,
            admin_state,
            admin_security,
        )
        .await
        {
            tracing::error!(%error, "coordinator administration server stopped");
        }
    });
    let self_heartbeat = spawn_self_heartbeat(
        Arc::clone(&observability),
        Duration::from_millis(config.state.heartbeat_interval_ms),
        Duration::from_millis(config.state.lease_ttl_ms),
    );
    // Keep local placement membership reconciled from shared state so this
    // coordinator serves the same node set as its peers (active-active).
    let membership_reconcile = spawn_membership_reconcile(
        Arc::clone(&observability),
        Arc::clone(&state),
        Duration::from_millis(config.state.heartbeat_interval_ms),
    );
    let instance_publication = spawn_instance_publication(
        Arc::clone(&observability),
        Duration::from_millis(config.state.heartbeat_interval_ms),
    );

    let metadata = MetadataHandle::default();
    let metadata_monitor =
        spawn_metadata_monitor(&config, Arc::clone(&observability), Arc::clone(&metadata));
    let mut revision_propagation = None;
    let mut control_server = None;
    let secure_control_enabled = config.control_tls.is_some();
    if let (Some(control_listen), Some(control_tls)) = (&config.control_listen, &config.control_tls)
    {
        let identity = WorkloadIdentity::new(
            control_tls.trust_domain.clone(),
            config.cluster_id.clone(),
            WorkloadRole::Coordinator,
            config.node_id.clone(),
        )?;
        let channel = ControlTlsChannel::load(
            control_tls.clone(),
            identity,
            WorkloadRole::Worker,
            CONTROL_TLS_RELOAD_INTERVAL,
        )?;
        let listener = TcpListener::bind(control_listen).await?;
        tracing::info!(listen = %control_listen, "coordinator serving worker mTLS control plane");
        if let Some(policy) = config
            .namespace_policy
            .clone()
            .filter(|_| metadata_monitor.is_some())
        {
            revision_propagation = Some(spawn_revision_propagation(
                Arc::clone(&observability),
                metadata,
                channel.clone(),
                policy,
                Duration::from_millis(config.state.heartbeat_interval_ms),
            ));
        }
        let state = Arc::clone(&state);
        control_server = Some(tokio::spawn(async move {
            if let Err(error) = serve_worker_control(listener, channel, state).await {
                tracing::error!(%error, "coordinator worker mTLS control plane stopped");
            }
        }));
    }

    let listener = TcpListener::bind(&config.listen).await?;
    observability.set_listeners_ready(true);
    tracing::info!(listen = %config.listen, "coordinator serving public control plane");
    // Bound concurrent control connections so a flood of idle peers cannot
    // exhaust memory/FDs (issue #111).
    let conn_limit = talon_transport::ConnectionLimit::new(MAX_CONTROL_CONNECTIONS);
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut connections = tokio::task::JoinSet::new();
    let stopped = observability.shutdown().stopped();
    tokio::pin!(stopped);
    let result = loop {
        tokio::select! {
            biased;
            _ = &mut stopped => break Ok(()),
            signal = tokio::signal::ctrl_c() => break signal.map_err(Into::into),
            _ = term.recv() => break Ok(()),
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = completed { tracing::warn!(%error, "control connection task failed"); }
                continue;
            }
            accepted = async {
                let permit = conn_limit.acquire().await;
                listener.accept().await.map(|v| (permit, v))
            } => {
                let (permit, (stream, peer)) = match accepted { Ok(v) => v, Err(e) => break Err(e.into()) };
                let state = Arc::clone(&state);
                connections.spawn(async move {
                    let _permit = permit;
                    let access = if secure_control_enabled { ControlAccess::PublicOnly } else { ControlAccess::Legacy };
                    if let Err(error) = handle_conn(stream, state, access, peer.ip()).await {
                        tracing::debug!(%peer, %error, "coordinator connection ended");
                    }
                });
            }
        }
    };
    observability.begin_shutdown();
    drop(listener);
    let drain = async {
        zone_watches.shutdown().await;
        self_heartbeat.abort();
        let _ = self_heartbeat.await;
        while let Some(result) = connections.join_next().await {
            if let Err(error) = result {
                tracing::warn!(%error, "control connection task failed during shutdown");
            }
        }
        if let Some(task) = control_server {
            let _ = task.await;
        }
        let _ = admin_server.await;
        membership_reconcile.abort();
        let _ = membership_reconcile.await;
        instance_publication.abort();
        let _ = instance_publication.await;
        if let Some(task) = metadata_monitor {
            task.abort();
            let _ = task.await;
        }
        if let Some(task) = revision_propagation {
            task.abort();
            let _ = task.await;
        }
        if let Err(error) = observability.remove_self().await {
            tracing::warn!(%error, "failed to release coordinator lease; waiting for expiry");
        }
    };
    if tokio::time::timeout(Duration::from_secs(20), drain)
        .await
        .is_err()
    {
        tracing::error!("coordinator drain deadline exceeded; terminating");
        std::process::exit(1);
    }
    result
}

fn state_error_code(error: &talon_coordinator::StateStoreError) -> talon_transport::DataErrorCode {
    use talon_coordinator::StateStoreError as E;
    use talon_transport::DataErrorCode as C;
    match error {
        E::Timeout { .. } => C::Timeout,
        E::Unavailable { .. } | E::Compacted { .. } | E::WatchLagged { .. } => C::Unavailable,
        _ => C::Internal,
    }
}

fn metadata_transport_code(error: &anyhow::Error) -> talon_transport::DataErrorCode {
    use talon_transport::{DataErrorCode as C, ReadFrameError as F};
    if let Some(frame) = error.downcast_ref::<F>() {
        return match frame {
            F::Eof => C::Unavailable,
            F::Timeout => C::Timeout,
            F::Io(error) if error.kind() == std::io::ErrorKind::TimedOut => C::Timeout,
            F::Io(_) => C::Unavailable,
            _ => C::Internal,
        };
    }
    if let Some(io) = error.downcast_ref::<std::io::Error>() {
        return match io.kind() {
            std::io::ErrorKind::TimedOut => C::Timeout,
            std::io::ErrorKind::InvalidInput | std::io::ErrorKind::InvalidData => C::Internal,
            _ => C::Unavailable,
        };
    }
    C::Internal
}

/// Construct the shared cluster-state store selected by configuration.
///
/// The memory backend is always available for development. The etcd and
/// Kubernetes backends are compiled in only when their features are enabled;
/// selecting one in a binary built without the matching feature is rejected at
/// configuration validation time, so the `not(feature)` arms here are
/// unreachable in practice and exist only to keep the match total.
async fn build_store(config: &CoordinatorConfig) -> anyhow::Result<Arc<dyn ClusterStateStore>> {
    // Only the production backends consume the request timeout; suppress the
    // unused-binding warning in builds without either feature.
    #[cfg_attr(
        not(any(feature = "etcd", feature = "kubernetes")),
        allow(unused_variables)
    )]
    let request_timeout = Duration::from_millis(config.state.request_timeout_ms);
    match config.state.backend {
        StateBackend::Memory => Ok(Arc::new(MemoryStateStore::new())),
        StateBackend::Etcd => {
            #[cfg(feature = "etcd")]
            {
                let etcd = config.etcd.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("etcd backend selected without [etcd] config")
                })?;
                let lease_ttl = Duration::from_millis(config.state.lease_ttl_ms);
                let store =
                    talon_coordinator::EtcdStateStore::connect(etcd, lease_ttl, request_timeout)
                        .await?;
                Ok(Arc::new(store))
            }
            #[cfg(not(feature = "etcd"))]
            anyhow::bail!(
                "etcd backend selected but this binary was built without the etcd feature"
            )
        }
        StateBackend::Kubernetes => {
            #[cfg(feature = "kubernetes")]
            {
                let kubernetes = config.kubernetes.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("kubernetes backend selected without [kubernetes] config")
                })?;
                let store =
                    talon_coordinator::KubernetesStateStore::connect(kubernetes, request_timeout)
                        .await?;
                Ok(Arc::new(store))
            }
            #[cfg(not(feature = "kubernetes"))]
            anyhow::bail!(
                "kubernetes backend selected but this binary was built without the kubernetes \
                 feature"
            )
        }
    }
}

/// Build the management security configuration from the environment (#85).
///
/// `TALON_COORDINATOR_AUTH_TOKEN` (>= 16 chars) enables bearer-token auth;
/// unset means authentication is disabled (proxy-terminated deployments).
/// `TALON_COORDINATOR_TRUST_FORWARDED=1` is parsed into the config but has no
/// effect yet: request audit logging is not implemented, so nothing reads
/// `X-Forwarded-For`. TLS is reverse-proxy terminated.
fn build_security_config() -> anyhow::Result<talon_coordinator::security::SecurityConfig> {
    use talon_coordinator::config::env_names;
    use talon_coordinator::security::{AuthMode, SecurityConfig};
    let auth = match std::env::var(env_names::AUTH_TOKEN) {
        Ok(token) if !token.is_empty() => AuthMode::BearerToken { token },
        _ => AuthMode::Disabled,
    };
    let trust_forwarded_headers = std::env::var(env_names::TRUST_FORWARDED)
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let config = SecurityConfig {
        auth,
        trust_forwarded_headers,
    };
    config
        .validate()
        .map_err(|error| anyhow::anyhow!("invalid management security configuration: {error}"))?;
    Ok(config)
}

fn spawn_membership_reconcile(
    observability: Arc<CoordinatorObservability>,
    state: Arc<Coordinator>,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            if let Err(error) = observability
                .reconcile_membership(state.service.membership())
                .await
            {
                // Non-fatal: local membership is left last-good and readiness is
                // retained only within the configured last-good grace.
                tracing::warn!(%error, "membership reconcile from shared state failed");
            } else {
                state.refresh_worker_proxy_membership();
            }
        }
    })
}

fn spawn_instance_publication(
    observability: Arc<CoordinatorObservability>,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            if let Err(error) = observability.publish_buffered_instances().await {
                tracing::warn!(%error, "buffered worker heartbeat publication failed");
            }
        }
    })
}

fn spawn_self_heartbeat(
    observability: Arc<CoordinatorObservability>,
    interval: Duration,
    lease_ttl: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            if let Err(error) = observability
                .upsert_status(observability.status(), lease_ttl)
                .await
            {
                tracing::warn!(%error, "coordinator status heartbeat failed");
            }
        }
    })
}
