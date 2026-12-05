//! Pre-registered metrics shared by request handling and the admin endpoint.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use talon_core::metrics::labels;
use talon_core::{Counter, Gauge, Histogram, Metrics, NodeMetricsSnapshot, RateMetric};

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

    pub(crate) fn refresh_values(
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

    pub(crate) fn snapshot(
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
