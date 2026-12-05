//! Page maintenance configuration, reports, metrics, and owned disk mutations.
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use talon_core::{Counter, Gauge, Histogram, Metrics, WorkerConfig};
use tokio::sync::Notify;

#[derive(Clone, Debug)]
pub struct PageGcConfig {
    pub tti_ms: u64,
    pub checkpoint_interval_ms: u64,
    pub interval_ms: u64,
    /// Watermark eviction limits; page GC and file cleanup always scan a full pass.
    pub scan_batch_size: usize,
    pub delete_batch_size: usize,
    pub io_concurrency: usize,
}
impl From<&WorkerConfig> for PageGcConfig {
    fn from(c: &WorkerConfig) -> Self {
        Self::from_settings(
            c,
            c.page_tti_hours,
            c.page_access_checkpoint_interval_minutes,
            c.page_gc_interval_minutes,
        )
    }
}
impl PageGcConfig {
    pub(crate) fn from_settings(
        config: &WorkerConfig,
        tti_hours: u64,
        checkpoint_interval_minutes: u64,
        interval_minutes: u64,
    ) -> Self {
        let (scan_batch_size, delete_batch_size) = config.maintenance_batch_limits();
        Self {
            tti_ms: tti_hours * 3_600_000,
            checkpoint_interval_ms: checkpoint_interval_minutes * 60_000,
            interval_ms: interval_minutes * 60_000,
            scan_batch_size,
            delete_batch_size,
            io_concurrency: config.page_gc_io_concurrency,
        }
    }
}
impl Default for PageGcConfig {
    fn default() -> Self {
        Self::from(&WorkerConfig::default())
    }
}

#[derive(Default, Debug)]
pub struct GcReport {
    pub checked: usize,
    pub reclaimed: usize,
    pub bytes: u64,
    pub completed_scan: bool,
}
#[derive(Default, Debug)]
pub struct CheckpointReport {
    pub blocks: usize,
    pub failures: usize,
    pub bytes: u64,
}

/// Disk cleanup progress. Pending and duration describe a completed pass.
#[derive(Default, Debug)]
pub struct CleanupReport {
    pub checked: usize,
    pub attempted: usize,
    pub removed: usize,
    pub errors: usize,
    pub pending: usize,
    pub completed_scan: bool,
    pub scan_seconds: f64,
}

/// Owned tasks finish their disk+metadata transaction even if the requester is cancelled.
#[derive(Default)]
pub(crate) struct Mutations {
    prefer_ring: bool,
    active: AtomicUsize,
    idle: Notify,
}
struct MutationGuard(Arc<Mutations>);
impl Drop for MutationGuard {
    fn drop(&mut self) {
        if self.0.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}
impl Mutations {
    pub fn new(prefer_ring: bool) -> Self {
        Self {
            prefer_ring,
            ..Self::default()
        }
    }
    #[cfg(test)]
    pub fn active_count(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }
    pub async fn run<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl std::future::Future<Output = T> + Send + 'static,
    ) -> T {
        self.spawn(work).await.expect("mutation task stopped")
    }

    /// Start an accepted mutation immediately; dropping the receiver does not
    /// cancel it, and drain includes the task before its first poll.
    pub fn spawn<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl std::future::Future<Output = T> + Send + 'static,
    ) -> tokio::sync::oneshot::Receiver<T> {
        self.active.fetch_add(1, Ordering::AcqRel);
        let guard = MutationGuard(self.clone());
        let request_id = talon_backend::http::worker_request_id();
        let work = talon_backend::http::WORKER_REQUEST_ID.scope(request_id, async move {
            let _guard = guard;
            work.await
        });
        if self.prefer_ring && talon_uring::on_ring() {
            talon_uring::spawn_local(work)
        } else {
            let (send, recv) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let _ = send.send(work.await);
            });
            recv
        }
    }
    pub async fn drain(&self) {
        loop {
            let idle = self.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.active.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }
}

#[derive(Clone)]
pub(crate) struct PageGcMetrics {
    pub scanned: Counter,
    pub ownership_checked: Counter,
    pub ownership_attempted: Counter,
    pub deleted: [Counter; 5],
    pub bytes: [Counter; 5],
    pub delete_errors: Counter,
    pub retries: Gauge,
    pub batch_duration: Histogram,
    pub scan_duration: Gauge,
    pub dirty_blocks: Gauge,
    pub dirty_age: Gauge,
    pub pending_deletions: Gauge,
    pub pending_rebuild_shards: Gauge,
    pub checkpoint_bytes: Counter,
    pub checkpoint_errors: Counter,
    pub checkpoint_at: Gauge,
    pub missing: Counter,
    pub corrupt: Counter,
    pub future: Counter,
    pub tti_seconds: Gauge,
    pub checkpoint_interval: Gauge,
    pub cleanup_scanned: Counter,
    pub cleanup_removed: Counter,
    pub cleanup_errors: Counter,
    pub cleanup_pending: Gauge,
    pub cleanup_scan_seconds: Gauge,
    pub cleanup_scan_at: Gauge,
}
impl PageGcMetrics {
    pub fn new(r: &Metrics, namespace: &str) -> Self {
        Self::with_scope(r, namespace, None)
    }
    pub fn with_scope(r: &Metrics, namespace: &str, scope: Option<&str>) -> Self {
        let c = |name, help| r.counter(name, help, Default::default());
        // Counts accumulate process-wide. Gauges describe one namespace's
        // policy or latest maintenance state and must never overwrite another's.
        let gauge_labels = match scope {
            Some(scope) => {
                talon_core::metrics::labels(&[("namespace", namespace), ("access_scope", scope)])
            }
            None => talon_core::metrics::labels(&[("namespace", namespace)]),
        };
        let g = |name, help| r.gauge(name, help, gauge_labels.clone());
        Self {
            cleanup_scanned: c("talon_worker_page_cleanup_scanned_total", "Disk entries examined for checkpoint leftovers."),
            cleanup_removed: c("talon_worker_page_cleanup_removed_total", "Leftover files and empty page directories removed."),
            cleanup_errors: c("talon_worker_page_cleanup_errors_total", "Failed disk cleanup operations; retried on the next pass."),
            cleanup_pending: g("talon_worker_page_cleanup_pending", "Paths with cleanup errors observed in the latest completed disk scan."),
            cleanup_scan_seconds: g("talon_worker_page_cleanup_scan_seconds", "Latest complete disk cleanup scan duration."),
            cleanup_scan_at: g("talon_worker_page_cleanup_scan_timestamp_seconds", "Last completed disk cleanup scan Unix timestamp."),
            ownership_checked: c("talon_worker_ownership_gc_checked_total", "Blocks checked against stable placement."),
            ownership_attempted: c("talon_worker_ownership_gc_attempted_total", "Cache units selected for ownership cleanup."),
            scanned: c("talon_worker_page_gc_scanned_total", "Pages examined by idle GC."),
            deleted: ["tti", "capacity", "superseded", "backend_deleted", "ownership"].map(|reason| r.counter("talon_worker_page_gc_reclaimed_total", "Pages successfully unlinked by reason.", talon_core::metrics::labels(&[("reason", reason)]))),
            bytes: ["tti", "capacity", "superseded", "backend_deleted", "ownership"].map(|reason| r.counter("talon_worker_page_gc_reclaimed_bytes_total", "Logical bytes successfully unlinked by reason; open descriptors may delay physical release.", talon_core::metrics::labels(&[("reason", reason)]))),
            delete_errors: c("talon_worker_page_gc_delete_errors_total", "Failed page unlink attempts."),
            retries: g("talon_worker_page_gc_pending_retries", "Retry pages observed in the latest complete scan."),
            batch_duration: r.histogram("talon_worker_page_gc_batch_seconds", "Idle GC scheduler slice duration.", Default::default()),
            scan_duration: g("talon_worker_page_gc_scan_seconds", "Total active time of the most recent complete idle scan."),
            dirty_blocks: g("talon_worker_page_access_dirty_blocks", "Blocks with uncheckpointed access or structural changes."),
            dirty_age: g("talon_worker_page_access_oldest_dirty_seconds", "Age of oldest uncheckpointed modification in dirty block summaries."),
            pending_deletions: g("talon_worker_page_access_pending_deletions", "Queued paged access block tombstones."),
            pending_rebuild_shards: g("talon_worker_page_access_pending_rebuild_shards", "Paged access shards with work that requires a full checkpoint."),
            checkpoint_bytes: c("talon_worker_page_access_checkpoint_bytes_total", "Access metadata bytes checkpointed."),
            checkpoint_errors: c("talon_worker_page_access_checkpoint_errors_total", "Failed access checkpoints."),
            checkpoint_at: g("talon_worker_page_access_checkpoint_timestamp_seconds", "Last successful access checkpoint Unix timestamp."),
            missing: c("talon_worker_page_access_recovery_missing_total", "Recovered pages without a valid access record."),
            corrupt: c("talon_worker_page_access_recovery_corrupt_total", "Pages in corrupt access checkpoints."),
            future: c("talon_worker_page_access_recovery_future_total", "Future access records rejected on recovery."),
            tti_seconds: g("talon_worker_page_tti_seconds", "Configured page time to idle; zero disables idle expiration."),
            checkpoint_interval: g("talon_worker_page_access_checkpoint_interval_seconds", "Configured access checkpoint period."),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maintenance_config_converts_hours_and_minutes() {
        let config = WorkerConfig {
            page_tti_hours: 24,
            page_access_checkpoint_interval_minutes: 2,
            page_gc_interval_minutes: 10,
            ..Default::default()
        };
        let gc = PageGcConfig::from(&config);
        assert_eq!(gc.tti_ms, 86_400_000);
        assert_eq!(gc.checkpoint_interval_ms, 120_000);
        assert_eq!(gc.interval_ms, 600_000);
    }
}
