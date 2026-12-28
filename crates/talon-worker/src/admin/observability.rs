//! Worker metrics, readiness, status snapshots, and HTTP administration API.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use talon_core::dynamic_config::WorkerDynamicConfig;
use talon_core::{NodeHealth, NodeInfo, NodeStatus, NODE_STATUS_SCHEMA_VERSION};
use tokio::net::TcpListener;

pub use crate::worker_metrics::{ActiveConnectionGuard, WorkerMetrics};
use crate::{BlockIndex, InFlightLoads};

/// Readiness of required worker dependencies.
pub struct WorkerReadiness {
    backend_ready: AtomicBool,
    store_ready: AtomicBool,
    dependencies_changed: tokio::sync::Notify,
    control_registered: AtomicBool,
    // Zero while healthy; a detected failure installs a monotonic deadline.
    control_failure_deadline_ms: AtomicU64,
    clock_started: Instant,
    shutting_down: AtomicBool,
}

impl Default for WorkerReadiness {
    fn default() -> Self {
        Self {
            backend_ready: AtomicBool::new(false),
            store_ready: AtomicBool::new(false),
            dependencies_changed: tokio::sync::Notify::new(),
            control_registered: AtomicBool::new(false),
            control_failure_deadline_ms: AtomicU64::new(0),
            clock_started: Instant::now(),
            shutting_down: AtomicBool::new(false),
        }
    }
}

impl WorkerReadiness {
    /// Mark origin backend initialization as ready or unavailable.
    pub fn set_backend_ready(&self, ready: bool) {
        self.backend_ready.store(ready, Ordering::Release);
        self.dependencies_changed.notify_waiters();
    }

    /// Mark local cache-store initialization as ready or unavailable.
    pub fn set_store_ready(&self, ready: bool) {
        self.store_ready.store(ready, Ordering::Release);
        self.dependencies_changed.notify_waiters();
    }

    async fn wait_until_locally_ready(&self) {
        loop {
            // Subscribe before checking so a concurrent bind cannot be missed.
            let changed = self.dependencies_changed.notified();
            if self.is_ready_assuming_control() {
                return;
            }
            changed.await;
        }
    }

    /// Mark coordinator registration and heartbeat state.
    pub fn set_control_registered(&self, ready: bool) {
        if ready {
            self.control_failure_deadline_ms.store(0, Ordering::Release);
        }
        self.control_registered.store(ready, Ordering::Release);
    }

    /// Bound an accepted registration after a detected control-plane failure.
    ///
    /// This does not enable registration. The deadline is checked by readers,
    /// so expiration does not depend on another heartbeat attempt. The caller
    /// derives `remaining` from the last accepted heartbeat, never a failed retry.
    pub fn limit_control_registration_to(&self, remaining: Duration) {
        let remaining_ms = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX);
        self.control_failure_deadline_ms.store(
            self.elapsed_ms().saturating_add(remaining_ms).max(1),
            Ordering::Release,
        );
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.clock_started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn control_is_registered(&self) -> bool {
        if !self.control_registered.load(Ordering::Acquire) {
            return false;
        }
        let deadline = self.control_failure_deadline_ms.load(Ordering::Acquire);
        deadline == 0 || self.elapsed_ms() < deadline
    }

    /// Mark process shutdown, which immediately removes readiness and liveness.
    pub fn set_shutting_down(&self, shutting_down: bool) {
        self.shutting_down.store(shutting_down, Ordering::Release);
    }

    /// Whether the worker can safely receive normal data-plane traffic.
    pub fn is_ready(&self) -> bool {
        self.is_ready_assuming_control() && self.control_is_registered()
    }

    fn is_ready_assuming_control(&self) -> bool {
        self.backend_ready.load(Ordering::Acquire)
            && self.store_ready.load(Ordering::Acquire)
            && self.is_live()
    }

    fn is_live(&self) -> bool {
        !self.shutting_down.load(Ordering::Acquire)
    }

    fn health(&self) -> NodeHealth {
        if self.is_ready() {
            NodeHealth::Healthy
        } else if self.is_ready_assuming_control() {
            NodeHealth::Degraded
        } else {
            NodeHealth::Unhealthy
        }
    }

    fn blocking_reasons(&self) -> Vec<&'static str> {
        let mut reasons = Vec::new();
        if !self.backend_ready.load(Ordering::Acquire) {
            reasons.push("backend_not_ready");
        }
        if !self.store_ready.load(Ordering::Acquire) {
            reasons.push("store_not_ready");
        }
        if !self.control_is_registered() {
            reasons.push("coordinator_not_registered");
        }
        if self.shutting_down.load(Ordering::Acquire) {
            reasons.push("shutting_down");
        }
        reasons
    }
}

/// Last observed and applied worker configuration.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ConfigReloadStatus {
    pub enabled: bool,
    pub applied_hash: Option<String>,
    pub observed_hash: Option<String>,
    pub last_error: Option<String>,
    pub config: Option<WorkerDynamicConfig>,
    pub effective_config: Option<serde_json::Value>,
    pub desired_config: Option<serde_json::Value>,
    pub restart_required: bool,
    pub pending_restart_fields: Vec<String>,
}

/// Shared worker observability state exposed to HTTP and heartbeats.
pub struct WorkerObservability {
    config_reload: std::sync::RwLock<ConfigReloadStatus>,
    namespace_runtime: std::sync::OnceLock<std::sync::Weak<crate::Worker>>,
    node: NodeInfo,
    cluster_id: String,
    admin_address: String,
    incarnation_id: String,
    build_version: String,
    started_at_unix_ms: u64,
    started: Instant,
    heartbeat_seq: AtomicU64,
    metrics: WorkerMetrics,
    readiness: WorkerReadiness,
    shutdown: Arc<talon_transport::shutdown::Shutdown>,
    index: Arc<BlockIndex>,
    inflight: Arc<InFlightLoads>,
    /// Deployment zone reported in status labels (ADR 0006).
    zone: Option<String>,
}

impl WorkerObservability {
    /// Create worker observability state with a random process incarnation.
    pub fn new(
        cluster_id: String,
        node: NodeInfo,
        admin_address: String,
        capacity_bytes: u64,
        index: Arc<BlockIndex>,
        inflight: Arc<InFlightLoads>,
    ) -> std::io::Result<Self> {
        Self::new_with_backend(
            cluster_id,
            node,
            admin_address,
            capacity_bytes,
            "azure",
            index,
            inflight,
        )
    }

    /// Create worker observability labeled with the selected object-store backend.
    pub fn new_with_backend(
        cluster_id: String,
        node: NodeInfo,
        admin_address: String,
        capacity_bytes: u64,
        backend: &str,
        index: Arc<BlockIndex>,
        inflight: Arc<InFlightLoads>,
    ) -> std::io::Result<Self> {
        Ok(Self {
            config_reload: Default::default(),
            namespace_runtime: std::sync::OnceLock::new(),
            node,
            cluster_id,
            admin_address,
            incarnation_id: generate_incarnation_id()?,
            build_version: env!("CARGO_PKG_VERSION").into(),
            started_at_unix_ms: now_unix_ms(),
            started: Instant::now(),
            heartbeat_seq: AtomicU64::new(0),
            metrics: WorkerMetrics::new_with_backend(capacity_bytes, backend),
            readiness: WorkerReadiness::default(),
            shutdown: Arc::default(),
            index,
            inflight,
            zone: None,
        })
    }

    pub fn set_config_reload_status(&self, status: ConfigReloadStatus) {
        *self.config_reload.write().unwrap() = status;
    }
    pub fn config_reload_status(&self) -> ConfigReloadStatus {
        self.config_reload.read().unwrap().clone()
    }

    /// Set the deployment zone reported in status labels (ADR 0006).
    pub fn with_zone(mut self, zone: Option<String>) -> Self {
        self.zone = zone;
        self
    }

    /// Aggregate residency across the worker's namespaces.
    pub fn attach_namespace_runtime(&self, worker: &Arc<crate::Worker>) {
        let _ = self.namespace_runtime.set(Arc::downgrade(worker));
    }

    fn residency(&self) -> (u64, u64, u64, u64) {
        if let Some(worker) = self
            .namespace_runtime
            .get()
            .and_then(std::sync::Weak::upgrade)
        {
            let namespaces = worker.namespace_runtimes();
            return namespaces.iter().fold(
                (0, 0, 0, 0),
                |(loads, blocks, pages, bytes), namespace| {
                    (
                        loads + namespace.inflight_count(),
                        blocks + namespace.block_count(),
                        pages + namespace.page_count(),
                        bytes + namespace.resident_bytes(),
                    )
                },
            );
        }
        (
            self.inflight.len() as u64,
            self.index.len() as u64,
            self.index.page_count(),
            self.index.resident_bytes(),
        )
    }

    /// Worker metric handles for data and control paths.
    pub fn metrics(&self) -> &WorkerMetrics {
        &self.metrics
    }

    pub fn shutdown(&self) -> &Arc<talon_transport::shutdown::Shutdown> {
        &self.shutdown
    }

    pub fn begin_shutdown(&self) {
        self.shutdown.begin();
        self.readiness.set_shutting_down(true);
    }

    /// Worker dependency readiness controls.
    pub fn readiness(&self) -> &WorkerReadiness {
        &self.readiness
    }

    /// Whether normal data-plane requests may be served.
    pub fn is_ready(&self) -> bool {
        self.readiness.is_ready()
    }

    /// Current process incarnation bound into control acknowledgements.
    pub fn incarnation_id(&self) -> &str {
        &self.incarnation_id
    }

    /// Build a fresh bounded status snapshot.
    pub fn status(&self) -> NodeStatus {
        self.status_inner(false)
    }

    /// Build the status proposed by an in-flight heartbeat.
    ///
    /// The control dependency is treated as ready in the proposed record, but
    /// local readiness is not changed. The coordinator persists this record
    /// before returning a positive Ack; only then does the worker commit the
    /// same transition locally. This lets an expired worker rejoin in one
    /// heartbeat without serving traffic before the heartbeat is accepted.
    pub fn status_for_heartbeat(&self) -> NodeStatus {
        self.status_inner(true)
    }

    /// Wait for a locally ready proposal without depending on a control grant.
    pub async fn initial_heartbeat(&self) -> NodeStatus {
        loop {
            self.readiness.wait_until_locally_ready().await;
            let status = self.status_for_heartbeat();
            if status.ready {
                return status;
            }
        }
    }

    fn status_inner(&self, assume_control_ready: bool) -> NodeStatus {
        let locally_ready = self.readiness.is_ready();
        let ready = if assume_control_ready {
            self.readiness.is_ready_assuming_control()
        } else {
            locally_ready
        };
        let (inflight_loads, block_count, page_count, resident_bytes) = self.residency();
        self.metrics.refresh_values(
            inflight_loads,
            block_count,
            page_count,
            resident_bytes,
            self.started,
            locally_ready,
        );
        NodeStatus {
            schema_version: NODE_STATUS_SCHEMA_VERSION,
            cluster_id: self.cluster_id.clone(),
            node: self.node.clone(),
            incarnation_id: self.incarnation_id.clone(),
            admin_address: Some(self.admin_address.clone()),
            build_version: self.build_version.clone(),
            started_at_unix_ms: self.started_at_unix_ms,
            reported_at_unix_ms: now_unix_ms().max(self.started_at_unix_ms),
            heartbeat_seq: self.heartbeat_seq.fetch_add(1, Ordering::Relaxed),
            health: if ready {
                NodeHealth::Healthy
            } else {
                self.readiness.health()
            },
            ready,
            metrics: self
                .metrics
                .snapshot(inflight_loads, block_count, page_count, resident_bytes),
            labels: {
                let mut labels: BTreeMap<_, _> = self
                    .zone
                    .iter()
                    .map(|zone| (talon_core::NODE_ZONE_LABEL.to_string(), zone.clone()))
                    .collect();
                let config = self.config_reload.read().unwrap();
                if let Some(hash) = &config.applied_hash {
                    labels.insert("config_hash".into(), hash.clone());
                }
                if config.restart_required {
                    labels.insert("config_restart_required".into(), "true".into());
                }
                if let Some(error) = &config.last_error {
                    labels.insert("config_error".into(), error.chars().take(64).collect());
                }
                labels
            },
        }
    }

    fn metrics_text(&self) -> String {
        let (loads, blocks, pages, bytes) = self.residency();
        self.metrics.refresh_values(
            loads,
            blocks,
            pages,
            bytes,
            self.started,
            self.readiness.is_ready(),
        );
        self.metrics.render()
    }
}

/// Serve the worker administration API until the listener closes.
pub async fn serve_admin(
    listener: TcpListener,
    observability: Arc<WorkerObservability>,
) -> std::io::Result<()> {
    axum::serve(listener, admin_router(observability)).await
}

fn admin_router(observability: Arc<WorkerObservability>) -> Router {
    Router::new()
        .route("/metrics", get(metrics_handler))
        .route("/healthz", get(health_handler))
        .route("/readyz", get(readiness_handler))
        .route("/api/v1/status", get(status_handler))
        .route("/api/v1/config", get(config_handler))
        .route(
            "/api/v1/namespaces/{namespace}/config",
            get(namespace_config_handler),
        )
        .with_state(observability)
}

async fn config_handler(State(state): State<Arc<WorkerObservability>>) -> impl IntoResponse {
    Json(state.config_reload_status())
}
async fn namespace_config_handler(
    State(state): State<Arc<WorkerObservability>>,
    Path(namespace): Path<String>,
) -> Response {
    let name = talon_core::NamespaceId::named(&namespace);
    if let Err(error) = name.validate() {
        return (StatusCode::BAD_REQUEST, error.to_string()).into_response();
    }
    let Some(runtime) = state
        .namespace_runtime
        .get()
        .and_then(std::sync::Weak::upgrade)
    else {
        return (StatusCode::SERVICE_UNAVAILABLE, "runtime unavailable").into_response();
    };
    let status = state.config_reload_status();
    match runtime.effective_namespace_settings(&name, status.config.as_ref()) {
        Ok(settings) => Json(serde_json::json!({"namespace": name.effective_name(), "applied_hash":status.applied_hash,
            "last_error":status.last_error,"settings":settings})).into_response(),
        Err(error) => (StatusCode::BAD_REQUEST, error).into_response(),
    }
}

async fn metrics_handler(State(state): State<Arc<WorkerObservability>>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.metrics_text(),
    )
}

async fn health_handler(State(state): State<Arc<WorkerObservability>>) -> Response {
    let live = state.readiness.is_live();
    let status = if live {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(serde_json::json!({
            "status": if live { "ok" } else { "shutting_down" }
        })),
    )
        .into_response()
}

async fn readiness_handler(State(state): State<Arc<WorkerObservability>>) -> Response {
    let ready = state.readiness.is_ready();
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(serde_json::json!({
            "ready": ready,
            "reasons": state.readiness.blocking_reasons(),
        })),
    )
        .into_response()
}

async fn status_handler(State(state): State<Arc<WorkerObservability>>) -> Response {
    let status = state.status();
    match status.validate() {
        Ok(()) => Json(status).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": error.to_string()})),
        )
            .into_response(),
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn generate_incarnation_id() -> std::io::Result<String> {
    let mut bytes = [0u8; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    let mut id = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(id, "{byte:02x}").expect("writing to a String cannot fail");
    }
    Ok(id)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use talon_core::{NodeId, NodeRole};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    fn observability() -> Arc<WorkerObservability> {
        Arc::new(
            WorkerObservability::new(
                "cluster-a".into(),
                NodeInfo {
                    id: NodeId::new("worker-1"),
                    address: "127.0.0.1:7001".into(),
                    role: NodeRole::Worker,
                },
                "127.0.0.1:8001".into(),
                4096,
                Arc::new(BlockIndex::new()),
                Arc::new(InFlightLoads::new()),
            )
            .unwrap(),
        )
    }

    #[test]
    fn connection_admission_metrics_report_capacity_and_saturation() {
        let metrics = WorkerMetrics::new(4096);
        metrics.set_connection_capacity(1024);
        metrics.record_connection_admission_saturation();

        let rendered = metrics.render();
        assert!(rendered.contains("talon_worker_connection_capacity 1024"));
        assert!(rendered.contains("talon_worker_connection_admission_saturated_total 1"));
    }

    #[test]
    fn backend_metrics_use_the_configured_backend_label() {
        let metrics = WorkerMetrics::new_with_backend(4096, "s3");
        metrics.record_backend_fetch_success(1024, Duration::from_millis(5));

        let rendered = metrics.render();
        assert!(rendered.contains("talon_worker_backend_fetch_bytes_total{backend=\"s3\"} 1024"));
        assert!(!rendered.contains("backend=\"azure\""));
    }

    #[test]
    fn status_and_readiness_reflect_dependencies() {
        let observability = observability();
        let initial = observability.status();
        assert_eq!(initial.health, NodeHealth::Unhealthy);
        assert!(!initial.ready);
        assert_eq!(initial.metrics.capacity_bytes, 4096);

        observability.readiness().set_backend_ready(true);
        observability.readiness().set_store_ready(true);
        assert_eq!(observability.status().health, NodeHealth::Degraded);

        let proposed = observability.status_for_heartbeat();
        assert!(proposed.ready);
        assert_eq!(proposed.health, NodeHealth::Healthy);
        assert!(!observability.is_ready());
        observability.readiness().set_control_registered(true);
        let ready = observability.status();
        assert!(ready.ready);
        assert_eq!(ready.health, NodeHealth::Healthy);
        ready.validate().unwrap();
    }

    #[test]
    fn heartbeat_failure_updates_metrics_and_readiness() {
        let observability = observability();
        observability.readiness().set_backend_ready(true);
        observability.readiness().set_store_ready(true);
        observability.readiness().set_control_registered(true);
        observability.metrics().record_heartbeat_success();
        observability.metrics().record_heartbeat_failure();
        observability.readiness().set_control_registered(false);

        let rendered = observability.metrics_text();
        assert!(rendered.contains("talon_worker_control_heartbeat_total{result=\"success\"} 1"));
        assert!(rendered.contains("talon_worker_control_heartbeat_total{result=\"failure\"} 1"));
        assert!(!observability.status().ready);
    }

    #[tokio::test]
    async fn failure_grace_expires_without_another_control_attempt_and_recovers() {
        let observability = observability();
        let readiness = observability.readiness();
        readiness.set_backend_ready(true);
        readiness.set_store_ready(true);
        readiness.limit_control_registration_to(Duration::from_secs(1));
        assert!(
            !observability.is_ready(),
            "there is no grace before an accepted heartbeat"
        );
        readiness.set_control_registered(true);
        readiness.limit_control_registration_to(Duration::from_millis(20));
        assert!(observability.is_ready());
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!observability.is_ready());
        assert!(readiness
            .blocking_reasons()
            .contains(&"coordinator_not_registered"));
        readiness.set_control_registered(true);
        assert!(observability.is_ready());
        readiness.limit_control_registration_to(Duration::from_secs(1));
        readiness.set_shutting_down(true);
        assert!(
            !observability.is_ready(),
            "grace never overrides local dependency failure or shutdown"
        );
    }

    #[test]
    fn healthy_registration_does_not_expire_between_long_heartbeat_intervals() {
        let readiness = WorkerReadiness {
            clock_started: Instant::now() - Duration::from_secs(60),
            ..WorkerReadiness::default()
        };
        readiness.set_backend_ready(true);
        readiness.set_store_ready(true);
        readiness.set_control_registered(true);
        assert!(readiness.is_ready());
        assert_eq!(
            readiness
                .control_failure_deadline_ms
                .load(Ordering::Acquire),
            0
        );
    }

    #[test]
    fn request_metrics_feed_prometheus_and_status_snapshot() {
        let observability = observability();
        observability
            .metrics()
            .record_request_success(4096, Duration::from_millis(2));
        observability
            .metrics()
            .record_request_error(Duration::from_millis(3));

        let status = observability.status();
        assert_eq!(status.metrics.requests_total, 2);
        assert_eq!(status.metrics.errors_total, 1);
        assert_eq!(status.metrics.bytes_served_total, 4096);
        let rendered = observability.metrics_text();
        assert!(rendered.contains("talon_worker_requests_total 2"));
        assert!(rendered.contains("talon_worker_request_errors_total 1"));
        assert!(rendered.contains("talon_worker_bytes_served_total 4096"));
        assert!(rendered.contains("talon_worker_request_duration_seconds_count 2"));
    }

    #[tokio::test]
    async fn admin_endpoints_expose_metrics_health_readiness_and_status() {
        let observability = observability();
        observability.readiness().set_backend_ready(true);
        observability.readiness().set_store_ready(true);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_admin(listener, Arc::clone(&observability)));

        let readiness = request(address, "/readyz").await;
        assert!(readiness.starts_with("HTTP/1.1 503 Service Unavailable"));
        assert!(readiness.contains("coordinator_not_registered"));

        observability.readiness().set_control_registered(true);
        let health = request(address, "/healthz").await;
        assert!(health.starts_with("HTTP/1.1 200 OK"));
        let readiness = request(address, "/readyz").await;
        assert!(readiness.starts_with("HTTP/1.1 200 OK"));

        let metrics = request(address, "/metrics").await;
        assert!(metrics.contains("talon_worker_requests_total"));
        assert!(metrics.contains("talon_worker_capacity_bytes 4096"));
        assert!(metrics.contains(concat!(
            "talon_worker_build_info{version=\"",
            env!("CARGO_PKG_VERSION"),
            "\"} 1"
        )));
        assert!(metrics.contains("talon_worker_active_connections 0"));
        assert!(metrics.contains("talon_worker_ready 1"));

        let status = request(address, "/api/v1/status").await;
        assert!(status.starts_with("HTTP/1.1 200 OK"));
        assert!(status.contains("\"cluster_id\":\"cluster-a\""));
        assert!(status.contains("\"ready\":true"));

        server.abort();
    }

    #[tokio::test]
    async fn admin_namespace_config_uses_first_live_worker() {
        use talon_core::{BackendStore, ObjectId, ObjectStat, WorkerConfig};

        struct UnusedOrigin;

        #[async_trait::async_trait]
        impl BackendStore for UnusedOrigin {
            async fn fetch_range(
                &self,
                _: &ObjectId,
                _: u64,
                _: u64,
            ) -> talon_core::Result<bytes::Bytes> {
                unreachable!("namespace configuration does not read objects")
            }

            async fn head(&self, _: &ObjectId) -> talon_core::Result<ObjectStat> {
                unreachable!("namespace configuration does not stat objects")
            }
        }

        let attach: fn(&WorkerObservability, &Arc<crate::Worker>) =
            WorkerObservability::attach_namespace_runtime;
        let open = |root: &std::path::Path, page_tti_hours| {
            Arc::new(
                crate::Worker::open_namespaces(
                    &WorkerConfig {
                        backend: Some("s3".into()),
                        small_object_threshold_bytes: 0,
                        l2_page_size_bytes: 4096,
                        page_tti_hours,
                        ..WorkerConfig::default()
                    },
                    Arc::new(crate::page_access_store::CacheRootLock::acquire(root).unwrap()),
                    Arc::new(UnusedOrigin),
                    crate::WorkerMetrics::new(0),
                )
                .unwrap(),
            )
        };

        let observability = observability();
        let guard: ActiveConnectionGuard = observability.metrics().track_connection();
        assert!(observability
            .metrics_text()
            .contains("talon_worker_active_connections 1"));
        drop(guard);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_admin(listener, observability.clone()));
        let url = "/api/v1/namespaces/tenant/config";
        assert!(request(address, url).await.starts_with("HTTP/1.1 503"));
        assert!(request(address, "/api/v1/namespaces/%2E%2E/config")
            .await
            .starts_with("HTTP/1.1 400"));

        let first_root = tempfile::tempdir().unwrap();
        let second_root = tempfile::tempdir().unwrap();
        let first = open(first_root.path(), 2);
        let second = open(second_root.path(), 7);
        attach(&observability, &first);
        attach(&observability, &second);

        let namespace = talon_core::NamespaceId::named("tenant");
        first.for_namespace(&namespace).await.unwrap();
        let response = request(address, url).await;
        assert!(response.starts_with("HTTP/1.1 200"));
        let body = response.split_once("\r\n\r\n").unwrap().1;
        let body: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(body["namespace"], "tenant");
        assert_eq!(body["settings"]["page_tti_hours"], 2);

        drop(first);
        assert!(request(address, url).await.starts_with("HTTP/1.1 503"));
        server.abort();
    }

    async fn request(address: std::net::SocketAddr, path: &str) -> String {
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        String::from_utf8(response).unwrap()
    }
}
