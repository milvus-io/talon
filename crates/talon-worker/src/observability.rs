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
use talon_core::metrics::labels;
use talon_core::{
    Counter, Gauge, Histogram, Metrics, NodeHealth, NodeInfo, NodeMetricsSnapshot, NodeStatus,
    RateMetric, NODE_STATUS_SCHEMA_VERSION,
};
use tokio::net::TcpListener;

use crate::{BlockIndex, InFlightLoads};

/// Pre-registered metric handles used on worker hot paths.
#[derive(Clone)]
pub struct WorkerMetrics {
    pub(crate) registry: Metrics,
    configured_capacity_bytes: u64,
    active_connection_count: Arc<AtomicU64>,
    connection_admission_saturated_total: Counter,
    requests_total: Counter,
    request_errors_total: Counter,
    bytes_served_total: Counter,
    cache_hits_total: Counter,
    cache_misses_total: Counter,
    l1_hits_total: Counter,
    l1_misses_total: Counter,
    l2_hits_total: Counter,
    l2_misses_total: Counter,
    l1_admissions_total: Counter,
    l1_evictions_total: Counter,
    backend_fetch_bytes_total: Counter,
    backend_fetch_errors_total: Counter,
    backend_retries_total: Counter,
    backend_timeouts_total: Counter,
    backend_write_bytes_total: Counter,
    backend_write_errors_total: Counter,
    backend_delete_total: Counter,
    backend_delete_errors_total: Counter,
    evictions_total: Counter,
    heartbeat_success_total: Counter,
    heartbeat_failure_total: Counter,
    request_duration_seconds: Histogram,
    backend_fetch_duration_seconds: Histogram,
    connection_capacity: Gauge,
    active_connections: Gauge,
    inflight_loads: Gauge,
    block_count: Gauge,
    page_count: Gauge,
    resident_bytes: Gauge,
    l1_pages: Gauge,
    l1_resident_bytes: Gauge,
    l1_capacity_bytes: Gauge,
    ready: Gauge,
    process_uptime_seconds: Gauge,
}

/// RAII guard that keeps the active-connection gauge accurate on every exit.
pub struct ActiveConnectionGuard {
    count: Arc<AtomicU64>,
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::Relaxed);
    }
}

impl WorkerMetrics {
    /// Create all worker metric families and initialize configured capacity.
    pub fn new(configured_capacity_bytes: u64) -> Self {
        Self::new_with_backend(configured_capacity_bytes, "azure")
    }

    /// Create worker metrics labeled with the configured object-store backend.
    pub fn new_with_backend(configured_capacity_bytes: u64, backend: &str) -> Self {
        let registry = Metrics::new();
        let backend_labels = labels(&[("backend", backend)]);
        registry
            .gauge(
                "talon_worker_build_info",
                "Worker build information.",
                labels(&[("version", env!("CARGO_PKG_VERSION"))]),
            )
            .set(1.0);
        let active_connection_count = Arc::new(AtomicU64::new(0));
        let connection_admission_saturated_total = registry.counter(
            "talon_worker_connection_admission_saturated_total",
            "Accept-loop waits caused by the worker-global data-plane connection budget being full.",
            BTreeMap::new(),
        );
        let requests_total = registry.counter(
            "talon_worker_requests_total",
            "Data-plane requests completed by the worker.",
            BTreeMap::new(),
        );
        let request_errors_total = registry.counter(
            "talon_worker_request_errors_total",
            "Data-plane requests completed with an error.",
            BTreeMap::new(),
        );
        let bytes_served_total = registry.counter(
            "talon_worker_bytes_served_total",
            "Bytes returned to data-plane clients.",
            BTreeMap::new(),
        );
        let cache_hits_total = registry.counter(
            "talon_worker_cache_hits_total",
            "Worker cache hits.",
            labels(&[("form", "whole")]),
        );
        let cache_misses_total = registry.counter(
            "talon_worker_cache_misses_total",
            "Worker cache misses.",
            labels(&[("form", "whole")]),
        );
        let l1_hits_total = registry.counter(
            "talon_worker_cache_tier_hits_total",
            "Worker cache hits by storage tier.",
            labels(&[("tier", "l1")]),
        );
        let l1_misses_total = registry.counter(
            "talon_worker_cache_tier_misses_total",
            "Worker cache misses by storage tier.",
            labels(&[("tier", "l1")]),
        );
        let l2_hits_total = registry.counter(
            "talon_worker_cache_tier_hits_total",
            "Worker cache hits by storage tier.",
            labels(&[("tier", "l2")]),
        );
        let l2_misses_total = registry.counter(
            "talon_worker_cache_tier_misses_total",
            "Worker cache misses by storage tier.",
            labels(&[("tier", "l2")]),
        );
        let l1_admissions_total = registry.counter(
            "talon_worker_l1_admissions_total",
            "Pages admitted or promoted into the L1 DRAM cache.",
            BTreeMap::new(),
        );
        let l1_evictions_total = registry.counter(
            "talon_worker_l1_evictions_total",
            "Pages evicted from the L1 DRAM cache.",
            BTreeMap::new(),
        );
        let backend_fetch_bytes_total = registry.counter(
            "talon_worker_backend_fetch_bytes_total",
            "Bytes fetched from the origin backend.",
            backend_labels.clone(),
        );
        let backend_fetch_errors_total = registry.counter(
            "talon_worker_backend_fetch_errors_total",
            "Origin backend range fetch failures.",
            backend_labels.clone(),
        );
        let backend_retries_total = registry.counter(
            "talon_worker_backend_retries_total",
            "Origin backend requests re-issued after a transient failure.",
            backend_labels.clone(),
        );
        let backend_timeouts_total = registry.counter(
            "talon_worker_backend_timeouts_total",
            "Origin backend request attempts that exceeded their deadline.",
            backend_labels.clone(),
        );
        let backend_write_bytes_total = registry.counter(
            "talon_worker_backend_write_bytes_total",
            "Bytes written through to the origin backend.",
            backend_labels.clone(),
        );
        let backend_write_errors_total = registry.counter(
            "talon_worker_backend_write_errors_total",
            "Origin backend object PUT failures.",
            backend_labels.clone(),
        );
        let backend_delete_total = registry.counter(
            "talon_worker_backend_delete_total",
            "Objects deleted from the origin backend.",
            backend_labels.clone(),
        );
        let backend_delete_errors_total = registry.counter(
            "talon_worker_backend_delete_errors_total",
            "Origin backend object DELETE failures.",
            backend_labels.clone(),
        );
        let evictions_total = registry.counter(
            "talon_worker_evictions_total",
            "Cache units evicted by the worker.",
            BTreeMap::new(),
        );
        let heartbeat_success_total = registry.counter(
            "talon_worker_control_heartbeat_total",
            "Control-plane heartbeat attempts by result.",
            labels(&[("result", "success")]),
        );
        let heartbeat_failure_total = registry.counter(
            "talon_worker_control_heartbeat_total",
            "Control-plane heartbeat attempts by result.",
            labels(&[("result", "failure")]),
        );
        let request_duration_seconds = registry.histogram(
            "talon_worker_request_duration_seconds",
            "Data-plane request latency in seconds.",
            BTreeMap::new(),
        );
        let backend_fetch_duration_seconds = registry.histogram(
            "talon_worker_backend_fetch_duration_seconds",
            "Origin backend range fetch latency in seconds.",
            backend_labels,
        );
        let connection_capacity = registry.gauge(
            "talon_worker_connection_capacity",
            "Configured worker-global data-plane connection capacity.",
            BTreeMap::new(),
        );
        let active_connections = registry.gauge(
            "talon_worker_active_connections",
            "Accepted data-plane connections currently being served.",
            BTreeMap::new(),
        );
        let inflight_loads = registry.gauge(
            "talon_worker_inflight_loads",
            "Backend loads currently in flight.",
            BTreeMap::new(),
        );
        let block_count = registry.gauge(
            "talon_worker_blocks",
            "Blocks currently indexed by the worker.",
            BTreeMap::new(),
        );
        let page_count = registry.gauge(
            "talon_worker_pages",
            "Materialized pages currently indexed by the worker.",
            BTreeMap::new(),
        );
        let resident_bytes = registry.gauge(
            "talon_worker_resident_bytes",
            "Allocated disk bytes of indexed cache data files (st_blocks * 512); excludes metadata and temporary files.",
            BTreeMap::new(),
        );
        let l1_pages = registry.gauge(
            "talon_worker_l1_pages",
            "Pages currently resident in the L1 DRAM cache.",
            BTreeMap::new(),
        );
        let l1_resident_bytes = registry.gauge(
            "talon_worker_l1_resident_bytes",
            "Payload bytes currently resident in the L1 DRAM cache.",
            BTreeMap::new(),
        );
        let l1_capacity_bytes = registry.gauge(
            "talon_worker_l1_capacity_bytes",
            "Configured L1 DRAM cache capacity in bytes.",
            BTreeMap::new(),
        );
        let capacity_bytes = registry.gauge(
            "talon_worker_capacity_bytes",
            "Configured worker cache capacity in bytes.",
            BTreeMap::new(),
        );
        capacity_bytes.set(configured_capacity_bytes as f64);
        let ready = registry.gauge(
            "talon_worker_ready",
            "Whether the worker is ready to serve normal traffic.",
            BTreeMap::new(),
        );
        let process_uptime_seconds = registry.gauge(
            "talon_worker_process_uptime_seconds",
            "Worker process uptime in seconds.",
            BTreeMap::new(),
        );

        Self {
            registry,
            configured_capacity_bytes,
            active_connection_count,
            connection_admission_saturated_total,
            requests_total,
            request_errors_total,
            bytes_served_total,
            cache_hits_total,
            cache_misses_total,
            l1_hits_total,
            l1_misses_total,
            l2_hits_total,
            l2_misses_total,
            l1_admissions_total,
            l1_evictions_total,
            backend_fetch_bytes_total,
            backend_fetch_errors_total,
            backend_retries_total,
            backend_timeouts_total,
            backend_write_bytes_total,
            backend_write_errors_total,
            backend_delete_total,
            backend_delete_errors_total,
            evictions_total,
            heartbeat_success_total,
            heartbeat_failure_total,
            request_duration_seconds,
            backend_fetch_duration_seconds,
            connection_capacity,
            active_connections,
            inflight_loads,
            block_count,
            page_count,
            resident_bytes,
            l1_pages,
            l1_resident_bytes,
            l1_capacity_bytes,
            ready,
            process_uptime_seconds,
        }
    }

    /// Record a successful data-plane request.
    pub fn record_request_success(&self, bytes: u64, elapsed: Duration) {
        self.requests_total.inc();
        self.bytes_served_total.add(bytes);
        self.request_duration_seconds.observe(elapsed.as_secs_f64());
    }

    /// Record a failed data-plane request.
    pub fn record_request_error(&self, elapsed: Duration) {
        self.requests_total.inc();
        self.request_errors_total.inc();
        self.request_duration_seconds.observe(elapsed.as_secs_f64());
    }

    /// Record a request rejected by per-namespace rate limiting.
    ///
    /// Labelled only by the exceeded metric, never by namespace, to keep the series
    /// bounded; per-namespace drill-down is a management-API concern. A throttle is
    /// a distinct outcome from success or error, so it does not touch the
    /// request success/error counters.
    pub fn record_rate_limited(&self, metric: RateMetric) {
        self.registry
            .counter(
                "talon_worker_rate_limited_total",
                "Requests rejected by per-namespace rate limiting, by exceeded metric.",
                labels(&[("metric", metric.label())]),
            )
            .inc();
    }

    /// Record a whole-block cache hit.
    pub fn record_cache_hit(&self) {
        self.cache_hits_total.inc();
    }

    /// Record a whole-block cache miss.
    pub fn record_cache_miss(&self) {
        self.cache_misses_total.inc();
    }

    /// Record an L1 DRAM hit.
    pub fn record_l1_hit(&self) {
        self.l1_hits_total.inc();
    }

    /// Record an L1 DRAM miss.
    pub fn record_l1_miss(&self) {
        self.l1_misses_total.inc();
    }

    /// Record an L2 NVMe hit.
    pub fn record_l2_hit(&self) {
        self.l2_hits_total.inc();
    }

    /// Record an L2 NVMe miss.
    pub fn record_l2_miss(&self) {
        self.l2_misses_total.inc();
    }

    /// Record a page admitted or promoted into L1.
    pub fn record_l1_admission(&self) {
        self.l1_admissions_total.inc();
    }

    /// Record a capacity eviction from L1.
    pub fn record_l1_eviction(&self) {
        self.l1_evictions_total.inc();
    }

    /// Set the configured L1 capacity.
    pub fn set_l1_capacity(&self, capacity_bytes: u64) {
        self.l1_capacity_bytes.set(capacity_bytes as f64);
    }

    /// Publish current L1 entry and byte residency.
    pub fn update_l1_residency(&self, pages: u64, resident_bytes: u64) {
        self.l1_pages.set(pages as f64);
        self.l1_resident_bytes.set(resident_bytes as f64);
    }

    /// Record a successful backend fetch.
    pub fn record_backend_fetch_success(&self, bytes: u64, elapsed: Duration) {
        self.backend_fetch_bytes_total.add(bytes);
        self.backend_fetch_duration_seconds
            .observe(elapsed.as_secs_f64());
    }

    /// Record a failed backend fetch.
    pub fn record_backend_fetch_error(&self, elapsed: Duration) {
        self.backend_fetch_errors_total.inc();
        self.backend_fetch_duration_seconds
            .observe(elapsed.as_secs_f64());
    }

    /// Record a backend request being re-issued after a transient failure.
    ///
    /// Retries succeed silently by design, so without this counter a degrading
    /// origin is invisible: reads keep working while latency and cost climb.
    pub fn record_backend_retry(&self) {
        self.backend_retries_total.inc();
    }

    /// Record a backend request attempt that exceeded its deadline.
    pub fn record_backend_timeout(&self) {
        self.backend_timeouts_total.inc();
    }

    /// Record one origin credential refresh outcome (workload identity).
    pub fn record_origin_credentials(&self, result: &'static str) {
        self.registry
            .counter(
                "talon_worker_origin_credentials_total",
                "Origin credential refresh outcomes.",
                labels(&[("result", result)]),
            )
            .inc();
    }

    /// Publish when the current origin credentials expire (unix seconds,
    /// `0` when the mechanism reports no expiry, credentials are static, or
    /// bucket routes have independent credentials).
    pub fn set_origin_credentials_expiry(&self, unix_seconds: f64) {
        self.registry
            .gauge(
                "talon_worker_origin_credentials_expiry_seconds",
                "Unix time when the current origin credentials expire; 0 when unknown or not applicable to multiple bucket routes.",
                labels(&[]),
            )
            .set(unix_seconds);
    }

    /// Record a successful write-through PUT of `bytes` to the origin backend.
    pub fn record_backend_write_success(&self, bytes: u64) {
        self.backend_write_bytes_total.add(bytes);
    }

    /// Record a failed write-through PUT.
    pub fn record_backend_write_error(&self) {
        self.backend_write_errors_total.inc();
    }

    /// Record a successful object DELETE at the origin backend.
    pub fn record_backend_delete_success(&self) {
        self.backend_delete_total.inc();
    }

    /// Record a failed object DELETE.
    pub fn record_backend_delete_error(&self) {
        self.backend_delete_errors_total.inc();
    }

    /// Record a successful control-plane heartbeat cycle.
    pub fn record_heartbeat_success(&self) {
        self.heartbeat_success_total.inc();
    }

    /// Record a failed control-plane heartbeat or registration cycle.
    pub fn record_heartbeat_failure(&self) {
        self.heartbeat_failure_total.inc();
    }

    /// Record a completed cache eviction.
    pub fn record_eviction(&self) {
        self.evictions_total.inc();
    }

    /// Publish the worker-global data-plane connection capacity.
    pub fn set_connection_capacity(&self, capacity: usize) {
        self.connection_capacity.set(capacity as f64);
    }

    /// Record an accept loop waiting for connection capacity.
    pub fn record_connection_admission_saturation(&self) {
        self.connection_admission_saturated_total.inc();
    }

    /// Increment active connections until the returned guard is dropped.
    pub fn track_connection(&self) -> ActiveConnectionGuard {
        self.active_connection_count.fetch_add(1, Ordering::Relaxed);
        ActiveConnectionGuard {
            count: Arc::clone(&self.active_connection_count),
        }
    }

    fn refresh_values(
        &self,
        inflight_loads: u64,
        block_count: u64,
        page_count: u64,
        resident_bytes: u64,
        started: Instant,
        ready: bool,
    ) {
        self.active_connections
            .set(self.active_connection_count.load(Ordering::Relaxed) as f64);
        self.inflight_loads.set(inflight_loads as f64);
        self.block_count.set(block_count as f64);
        self.page_count.set(page_count as f64);
        self.resident_bytes.set(resident_bytes as f64);
        self.ready.set(u8::from(ready) as f64);
        self.process_uptime_seconds
            .set(started.elapsed().as_secs_f64());
    }

    fn snapshot(
        &self,
        inflight_loads: u64,
        block_count: u64,
        page_count: u64,
        resident_bytes: u64,
    ) -> NodeMetricsSnapshot {
        NodeMetricsSnapshot {
            requests_total: self.requests_total.get(),
            errors_total: self.request_errors_total.get(),
            bytes_served_total: self.bytes_served_total.get(),
            cache_hits_total: self.cache_hits_total.get(),
            cache_misses_total: self.cache_misses_total.get(),
            backend_errors_total: self.backend_fetch_errors_total.get(),
            evictions_total: self.evictions_total.get(),
            inflight_loads,
            block_count,
            page_count,
            resident_bytes,
            capacity_bytes: self.configured_capacity_bytes,
            state_snapshot_age_ms: 0,
        }
    }

    /// Render the worker registry in Prometheus text exposition format.
    pub fn render(&self) -> String {
        let mut output = self.registry.render();
        output.push_str(&talon_telemetry::metrics());
        output
    }
}

/// Readiness of required worker dependencies.
pub struct WorkerReadiness {
    backend_ready: AtomicBool,
    store_ready: AtomicBool,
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
    }

    /// Mark local cache-store initialization as ready or unavailable.
    pub fn set_store_ready(&self, ready: bool) {
        self.store_ready.store(ready, Ordering::Release);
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
        self.backend_ready.load(Ordering::Acquire)
            && self.store_ready.load(Ordering::Acquire)
            && self.control_is_registered()
            && !self.shutting_down.load(Ordering::Acquire)
    }

    fn is_ready_assuming_control(&self) -> bool {
        self.backend_ready.load(Ordering::Acquire)
            && self.store_ready.load(Ordering::Acquire)
            && !self.shutting_down.load(Ordering::Acquire)
    }

    fn is_live(&self) -> bool {
        !self.shutting_down.load(Ordering::Acquire)
    }

    fn health(&self) -> NodeHealth {
        if self.is_ready() {
            NodeHealth::Healthy
        } else if self.backend_ready.load(Ordering::Acquire)
            && self.store_ready.load(Ordering::Acquire)
            && self.is_live()
        {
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
