//! Instrumented worker cache request runtime.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

mod async_eviction;
mod background;
mod cache_routing;
mod load;
mod namespaces;
pub use namespaces::Worker;
mod origin_head;
mod ownership_gc;
mod stale_gc;
pub use background::WorkerBackground;
mod page_maintenance;
#[cfg(test)]
mod page_tti_tests;
#[cfg(test)]
mod small_tests;
use crate::page_gc::{Mutations, PageGcConfig, PageGcMetrics};

#[cfg(test)]
const TEST_PAGE_GC: PageGcConfig = PageGcConfig {
    tti_ms: 0,
    checkpoint_interval_ms: 60_000,
    interval_ms: 600_000,
    scan_batch_size: 4096,
    delete_batch_size: 256,
    io_concurrency: 4,
};
use crate::clock::AccessClock;
use crate::page_lifecycle::{PageLifecycle, ScanCursor};
use crate::small_store::{IdleRecencyCursor, OwnershipLimit, SmallObjectStore};

use futures::stream::FuturesUnordered;
use futures::StreamExt;
use talon_core::{
    Backend, BackendStore, BlockForm, BlockHandle, BlockId, BlockMeta, Error, ObjectId, ObjectStat,
    ObjectStore, PageIndex, Version, UNCHECKED_VERSION,
};
use talon_transport::data::{CachedBlockPutRequest, CachedRangeRequest, RangeRequest};
use talon_transport::frame::{HEADER_LEN, MAX_PAYLOAD_LEN};
use talon_transport::{codec, ControlMessage, ObjectEntry, MAX_CONTROL_PAYLOAD_LEN};

use crate::data_error::{origin_result, CacheMiss};
use crate::{catalog::DiskId, index::BlockShape};
use crate::{
    miss::touched_pages, BlockIndex, CacheUnit, InFlightLoads, LoadKey, Lru, MemoryInsert,
    MemoryStore, NamespaceRateLimiter, PagedBlockStore, WholeBlockStore, WorkerMetrics,
};

/// Default lifetime of a cached resolved object version.
///
/// A short TTL keeps warm cache hits from paying a backend `HEAD` per read
/// while still bounding how long a source overwrite can go unnoticed on the
/// read path; the conditional GET (`If-Match`) is the hard correctness guard
/// that catches an overwrite inside the window (issue #163).
const DEFAULT_VERSION_TTL: Duration = Duration::from_secs(3);

/// Maximum number of objects that can be returned by one non-paginated
/// `ListObjects` control request.
const MAX_LIST_OBJECTS: usize = 10_000;

/// Maximum backend pages drained by one non-paginated `ListObjects` request.
const MAX_LIST_PAGES: usize = 20;

/// Objects requested per backend page.
const LIST_PAGE_SIZE: u32 = 1000;

/// Default maximum number of independent miss runs one paged read may poll at
/// once. This bounds a heavily fragmented block's backend and page-commit I/O.
use talon_core::config::{DEFAULT_LOAD_INFLIGHT_BYTES, DEFAULT_PAGED_MISS_RUN_CONCURRENCY};

/// A per-object resolved version with the instant it was resolved.
struct CachedVersion {
    version: Version,
    /// Total object length reported by the same `HEAD`, so the paged path can
    /// compute a block's logical length (the last block is usually short)
    /// without a second round trip.
    object_len: u64,
    resolved_at: Instant,
}

/// How the serve loop should transmit a range's bytes to the client.
///
/// The whole point is to avoid pulling a resident block through user space: when
/// the request lies entirely within a single already-cached block, the runtime
/// hands back an open file descriptor over the exact sub-range so the caller can
/// stream it with `sendfile(2)` (zero-copy, no per-request allocation). Every
/// other shape — a cache miss, or a request spanning block boundaries — falls
/// back to the in-memory byte path.
pub enum ServeOutcome {
    /// Serve these bytes with `sendfile` straight from the block file's fd.
    Sendfile(BlockHandle),
    /// Serve these segments with one `sendfile` each, in order. A paged block
    /// keeps every page in its own file, so a read spanning N pages is N
    /// contiguous runs rather than one — still zero-copy, just N calls.
    SendfileMany(Vec<BlockHandle>),
    /// Serve these already-in-memory bytes (miss just fetched, or a stitched
    /// multi-block read).
    Bytes(bytes::Bytes),
}

/// Shared state required to serve instrumented data-plane range requests.
#[derive(Clone)]
pub struct WorkerRuntime {
    /// Latest control-plane observation, shared by runtime clones.
    dynamic_settings: Arc<arc_swap::ArcSwapOption<talon_core::dynamic_config::WorkerDynamicConfig>>,
    membership: Arc<Mutex<Option<Arc<MembershipSnapshot>>>>,
    membership_changed: tokio::sync::watch::Sender<()>,
    namespace: talon_core::NamespaceId,
    cache_identity: namespaces::CacheIdentity,
    namespace_parent: std::sync::Weak<namespaces::NamespaceRuntimes>,
    /// Fine-grained DRAM page cache. L1 is inclusive: every page has an L2
    /// whole-block parent.
    l1: Arc<MemoryStore>,
    /// Ordinary whole-block local-NVMe cache.
    store: Arc<WholeBlockStore>,
    /// Packed small-object L2 cache, independent of whole-block and paged storage.
    small: Option<Arc<SmallObjectStore>>,
    /// Per-page L2 cache, enabled when the worker runs in paged mode. When set,
    /// a miss materializes only the pages a read touches instead of the whole
    /// (256 MiB default) block, and eviction reclaims individual pages.
    paged: Option<Arc<PagedBlockStore>>,
    index: Arc<BlockIndex>,
    inflight: Arc<InFlightLoads>,
    /// Admitted LOAD RPCs across all clients and runtime clones.
    load_slots: Arc<tokio::sync::Semaphore>,
    /// Payload reservations shared by all single and batch LOADs.
    load_bytes: Arc<tokio::sync::Semaphore>,
    load_inflight_bytes: u64,
    /// Recovered credential scopes stay unbound until a request resolves their
    /// backend. Runtime clones share the binding without sharing cache state
    /// with any other credential scope.
    backend: Arc<OnceLock<Arc<dyn BackendStore>>>,
    background_heads: Option<Arc<origin_head::OriginHeads>>,
    /// Backend selected by the worker process. Optional only so unit-test
    /// runtimes that do not exercise backend routing retain their compact
    /// constructors.
    configured_backend: Option<Backend>,
    block_size: u32,
    metrics: WorkerMetrics,
    /// Byte-accounted LRU driving capacity enforcement/eviction (issue #159).
    lru: Arc<Lru>,
    /// Maximum resident cache bytes before eviction reclaims the coldest blocks.
    /// `0` disables capacity enforcement (unbounded — tests/dev only).
    capacity_bytes: u64,
    /// Maximum independent paged miss runs a single read may fetch and commit
    /// concurrently. This is a per-read bound; backend-wide connection and I/O
    /// scheduling remains owned by the shared client/runtime.
    paged_miss_run_concurrency: usize,
    /// Short-TTL cache of resolved object versions, so a warm read does not pay
    /// a backend `HEAD` per request (issue #163).
    version_cache: Arc<Mutex<HashMap<ObjectId, CachedVersion>>>,
    version_ttl: Duration,
    /// Worker-global per-namespace rate limiter; disabled unless configured.
    rate_limiter: Arc<NamespaceRateLimiter>,
    page_lifecycle: Arc<PageLifecycle>,
    page_clock: Arc<AccessClock>,
    page_gc_config: PageGcConfig,
    page_gc_metrics: PageGcMetrics,
    page_mutations: Arc<Mutations>,
    fallback_background_io: Arc<tokio::sync::Semaphore>,
    background_budget: Option<Arc<crate::background::BackgroundBudget>>,
    page_scan: Arc<tokio::sync::Mutex<ScanCursor>>,
    page_checkpoint: Arc<tokio::sync::Mutex<page_maintenance::CheckpointCursor>>,
    small_idle_cursor: Arc<tokio::sync::Mutex<SmallIdleCursor>>,
    small_capacity_eviction: Arc<tokio::sync::Mutex<async_eviction::SmallCapacityPhase>>,
    page_cleanup: Arc<tokio::sync::Mutex<crate::page_cleanup::CleanupCursor>>,
}

#[derive(Default)]
struct SmallIdleCursor {
    block: (usize, usize),
    recency: IdleRecencyCursor,
}

/// Placement data published by the control plane; GC never performs discovery.
#[derive(Clone)]
struct MembershipSnapshot {
    members: Vec<talon_transport::ZonedNodeInfo>,
    valid_until: Instant,
    generation: u64,
    validity_epoch: u64,
    // Each namespace has an independent admission revision sequence.
    scan_limits: Arc<HashMap<namespaces::CacheIdentity, OwnershipLimits>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct OwnershipLimits {
    block: u64,
    small: Option<OwnershipLimit>,
}

enum RuntimeIndex {
    Existing(Arc<BlockIndex>),
    RecoveredCatalog(Arc<BlockIndex>),
}

impl WorkerRuntime {
    /// Create a request runtime over an initialized cache and backend.
    ///
    /// `capacity_bytes` bounds resident cache bytes; on each commit the runtime
    /// evicts the coldest unpinned blocks back under the cap (issue #159). A
    /// `capacity_bytes` of `0` disables enforcement (unbounded). The eviction
    /// tracker is seeded from `index` so blocks already resident from an on-disk
    /// scan count against capacity immediately.
    pub fn new(
        store: WholeBlockStore,
        index: Arc<BlockIndex>,
        inflight: Arc<InFlightLoads>,
        backend: Arc<dyn BackendStore>,
        block_size: u32,
        capacity_bytes: u64,
        metrics: WorkerMetrics,
    ) -> Self {
        Self::new_with_l1(
            store,
            None,
            index,
            inflight,
            backend,
            block_size,
            capacity_bytes,
            0,
            0,
            metrics,
        )
    }

    /// Create a runtime with an explicit L1 DRAM tier over the L2 NVMe store.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_l1(
        store: WholeBlockStore,
        paged: Option<PagedBlockStore>,
        index: Arc<BlockIndex>,
        inflight: Arc<InFlightLoads>,
        backend: Arc<dyn BackendStore>,
        block_size: u32,
        capacity_bytes: u64,
        l1_capacity_bytes: u64,
        l1_page_size_bytes: u64,
        metrics: WorkerMetrics,
    ) -> Self {
        Self::new_with_l1_policy(
            store,
            paged,
            None,
            RuntimeIndex::Existing(index),
            inflight,
            backend,
            block_size,
            capacity_bytes,
            l1_capacity_bytes,
            l1_page_size_bytes,
            metrics,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_with_l1_policy(
        store: WholeBlockStore,
        paged: Option<PagedBlockStore>,
        small: Option<Arc<SmallObjectStore>>,
        index: RuntimeIndex,
        inflight: Arc<InFlightLoads>,
        backend: Arc<dyn BackendStore>,
        block_size: u32,
        capacity_bytes: u64,
        l1_capacity_bytes: u64,
        l1_page_size_bytes: u64,
        metrics: WorkerMetrics,
        track_blocks: bool,
    ) -> Self {
        let lru_started = Instant::now();
        let (index, catalog_ready) = match index {
            RuntimeIndex::Existing(index) => {
                index.prepare_runtime_recovery();
                (index, false)
            }
            RuntimeIndex::RecoveredCatalog(index) => (index, true),
        };
        let mut units = Vec::new();
        let mut blocks = index.len();
        if let Some(small) = &small {
            let track_small_blocks = track_blocks && !small.has_recency();
            if track_small_blocks {
                blocks += small.len();
            }
            small.restore_policy_units(&index, &mut units, track_small_blocks);
        }
        if !catalog_ready {
            index.enable_compact_policy(track_blocks);
        }
        let lru = Arc::new(Lru::from_recovered(
            index.clone(),
            units,
            blocks,
            track_blocks,
        ));
        let lru_ms = lru_started.elapsed().as_secs_f64() * 1000.0;
        let access_started = Instant::now();
        if let Some(small) = &small {
            small.bind_policy(lru.clone());
        }
        tracing::info!(root = %store.root().display(), lru_ms,
            small_access_ms = access_started.elapsed().as_secs_f64() * 1000.0,
            "cache runtime policy and access restored");
        let l1 = Arc::new(MemoryStore::with_limits(
            l1_capacity_bytes,
            l1_page_size_bytes,
        ));
        metrics.set_l1_capacity(l1_capacity_bytes);
        let page_lifecycle = Arc::new(PageLifecycle::with_index(index.clone(), false));
        let cleanup_root = paged.as_ref().map_or_else(
            || store.root().join("paged"),
            |paged| paged.root().to_owned(),
        );
        // Residency gauges may already include other namespaces sharing these metrics.
        Self {
            membership: Arc::new(Mutex::new(None)),
            membership_changed: tokio::sync::watch::channel(()).0,
            namespace: talon_core::NamespaceId::default(),
            cache_identity: namespaces::CacheIdentity::new(
                &talon_core::NamespaceId::default(),
                None,
            ),
            namespace_parent: std::sync::Weak::new(),
            l1,
            page_cleanup: Arc::new(tokio::sync::Mutex::new(
                crate::page_cleanup::CleanupCursor::new(cleanup_root),
            )),
            store: Arc::new(store),
            small,
            paged: paged.map(Arc::new),
            index,
            inflight,
            load_slots: Arc::new(tokio::sync::Semaphore::new(8)),
            load_bytes: Arc::new(tokio::sync::Semaphore::new(1 << 30)),
            load_inflight_bytes: DEFAULT_LOAD_INFLIGHT_BYTES,
            backend: Arc::new(OnceLock::from(backend)),
            background_heads: None,
            configured_backend: None,
            block_size,
            page_gc_metrics: PageGcMetrics::new(&metrics.registry, talon_core::DEFAULT_NAMESPACE),
            metrics,
            lru,
            capacity_bytes,
            dynamic_settings: Arc::new(arc_swap::ArcSwapOption::empty()),
            paged_miss_run_concurrency: DEFAULT_PAGED_MISS_RUN_CONCURRENCY,
            version_cache: Arc::new(Mutex::new(HashMap::new())),
            version_ttl: DEFAULT_VERSION_TTL,
            rate_limiter: Arc::new(NamespaceRateLimiter::disabled()),
            page_lifecycle,
            page_clock: Arc::new(AccessClock::new()),
            page_gc_config: PageGcConfig::default(),
            page_mutations: Arc::new(Mutations::default()),
            fallback_background_io: Arc::new(tokio::sync::Semaphore::new(4)),
            background_budget: None,
            page_scan: Arc::new(tokio::sync::Mutex::new(ScanCursor::default())),
            page_checkpoint: Arc::default(),
            small_idle_cursor: Arc::new(tokio::sync::Mutex::new(SmallIdleCursor::default())),
            small_capacity_eviction: Arc::new(tokio::sync::Mutex::new(Default::default())),
        }
    }

    /// Publish retained membership from the control-plane refresh task.
    ///
    /// `observed` is the query start time, so network time consumes validity.
    /// Missing or invalid observations expire the previous snapshot. Its topology
    /// and admission boundary survive failures so recovery cannot widen a sweep.
    /// Logical membership changes capture a block boundary and wake maintenance.
    fn publish_membership(
        &self,
        view: Option<talon_core::worker_membership::WorkerDiscovery>,
        observed: Instant,
        capture_limits: impl FnOnce() -> HashMap<namespaces::CacheIdentity, OwnershipLimits>,
    ) -> anyhow::Result<()> {
        let snapshot = (|| {
            let Some(view) = view else {
                return Ok(None);
            };
            let valid_until = observed
                .checked_add(Duration::from_millis(view.valid_for_ms))
                .ok_or_else(|| anyhow::anyhow!("invalid membership validity"))?;
            anyhow::ensure!(Instant::now() < valid_until, "expired membership");
            let registry = talon_core::worker_membership::MemberRegistry {
                members: view.workers.into_iter().map(|w| w.member).collect(),
                ..Default::default()
            };
            registry.validate().map_err(anyhow::Error::msg)?;
            // Instance health and addresses must not move logical ownership.
            let mut members: Vec<_> = registry
                .members
                .into_iter()
                .filter(|m| !m.retired)
                .map(|m| talon_transport::ZonedNodeInfo {
                    info: talon_core::NodeInfo {
                        id: talon_core::NodeId::new(m.worker_id),
                        address: String::new(),
                        role: talon_core::NodeRole::Worker,
                    },
                    zone: m.zone,
                })
                .collect();
            members.sort_unstable_by(|a, b| a.info.id.0.cmp(&b.info.id.0));
            Ok(Some((members, valid_until)))
        })();
        let mut held = self.membership.lock().unwrap();
        match snapshot {
            Ok(Some((members, valid_until))) => {
                let changed = held.as_ref().map_or(true, |old| old.members != members);
                let restored = held
                    .as_ref()
                    .is_some_and(|old| Instant::now() >= old.valid_until);
                let validity_epoch = held.as_ref().map_or(1, |old| {
                    old.validity_epoch
                        .checked_add(u64::from(restored))
                        .expect("membership validity epoch exhausted")
                });
                let (generation, scan_limits) = if changed {
                    (
                        held.as_ref().map_or(1, |old| {
                            old.generation
                                .checked_add(1)
                                .expect("membership generation exhausted")
                        }),
                        Arc::new(capture_limits()),
                    )
                } else {
                    let old = held.as_ref().expect("unchanged membership");
                    (old.generation, old.scan_limits.clone())
                };
                *held = Some(Arc::new(MembershipSnapshot {
                    members,
                    valid_until,
                    generation,
                    validity_epoch,
                    scan_limits,
                }));
                drop(held);
                if changed || restored {
                    self.membership_changed.send_replace(());
                }
                Ok(())
            }
            result => {
                if let Some(old) = held.as_mut() {
                    Arc::make_mut(old).valid_until = Instant::now();
                }
                result.map(|_| ())
            }
        }
    }

    #[cfg(test)]
    fn update_membership(
        &self,
        view: Option<talon_core::worker_membership::WorkerDiscovery>,
        observed: Instant,
    ) -> anyhow::Result<()> {
        self.publish_membership(view, observed, || {
            HashMap::from([(self.cache_identity.clone(), self.capture_ownership_limits())])
        })
    }

    fn capture_ownership_limits(&self) -> OwnershipLimits {
        OwnershipLimits {
            block: self.index.ownership_admission_ceiling(),
            small: self
                .small
                .as_ref()
                .and_then(|small| small.ownership_limit(true)),
        }
    }

    fn capture_supplemental_limits(
        &self,
        expected: &MembershipSnapshot,
    ) -> Option<OwnershipLimits> {
        // Keep the generation check and consumption of the admission marker
        // atomic with respect to publication of a new event boundary.
        let held = self.membership.lock().unwrap();
        let current = held.as_ref()?;
        if current.generation != expected.generation || Instant::now() >= current.valid_until {
            return None;
        }
        Some(OwnershipLimits {
            block: self.index.ownership_admission_ceiling(),
            small: self
                .small
                .as_ref()
                .and_then(|small| small.ownership_limit(false)),
        })
    }

    fn membership_snapshot(&self) -> Option<Arc<MembershipSnapshot>> {
        self.membership
            .lock()
            .unwrap()
            .as_ref()
            .filter(|snapshot| Instant::now() < snapshot.valid_until)
            .cloned()
    }

    fn membership_is_current(&self, expected: &Arc<MembershipSnapshot>) -> bool {
        self.membership_snapshot()
            .is_some_and(|current| current.generation == expected.generation)
    }

    #[cfg(test)]
    fn with_test_maintenance(mut self) -> Self {
        self.fallback_background_io =
            Arc::new(tokio::sync::Semaphore::new(TEST_PAGE_GC.io_concurrency));
        self.page_gc_config = TEST_PAGE_GC;
        self
    }

    /// Bound independent page-miss runs polled concurrently by one read.
    ///
    /// Production configuration rejects zero; clamping here keeps compact unit
    /// test runtimes safe when they construct a runtime directly.
    pub fn with_paged_miss_run_concurrency(mut self, concurrency: usize) -> Self {
        self.paged_miss_run_concurrency = concurrency.max(1);
        self
    }

    /// Publish tuning shared by existing and future namespace runtimes.
    pub(crate) fn update_dynamic_settings(
        &self,
        config: talon_core::dynamic_config::WorkerDynamicConfig,
    ) {
        if let Some(registry) = self.registry() {
            registry.publish_settings(config);
        } else {
            if let Some(budget) = &self.background_budget {
                budget.update(&config);
            }
            self.dynamic_settings.store(Some(Arc::new(config)));
            self.refresh_tti_gauge();
        }
    }

    fn refresh_tti_gauge(&self) {
        self.page_gc_metrics
            .tti_seconds
            .set(self.current_tti_ms() as f64 / 1000.0);
    }

    fn serves_namespace(&self, namespace: &talon_core::NamespaceId) -> bool {
        self.namespace.effective_name() == namespace.effective_name()
    }

    fn current_tti_ms(&self) -> u64 {
        self.dynamic_settings
            .load()
            .as_ref()
            .and_then(|c| {
                c.settings_for(self.namespace.effective_name())
                    .page_tti_hours
            })
            .map(|hours| hours * 3_600_000)
            .unwrap_or(self.page_gc_config.tti_ms)
    }

    pub(crate) fn validate_dynamic_tti(
        &self,
        config: &talon_core::dynamic_config::WorkerDynamicConfig,
    ) -> Result<(), String> {
        if let Some(registry) = self.registry() {
            registry.validate_settings(config)?;
        }
        let validate = |runtime: &Self| -> Result<(), String> {
            if let Some(hours) = config
                .settings_for(runtime.namespace.effective_name())
                .page_tti_hours
            {
                talon_core::config::validate_page_tti(
                    hours * 3_600_000,
                    runtime.paged.is_some() || runtime.small.is_some(),
                    runtime.page_gc_config.checkpoint_interval_ms,
                )
                .map_err(|e| e.to_string())?;
            }
            Ok(())
        };
        validate(self)?;
        if let Some(registry) = self.registry() {
            for runtime in registry.snapshot() {
                validate(&runtime)?;
            }
        }
        Ok(())
    }

    fn current_paged_miss_run_concurrency(&self) -> usize {
        self.dynamic_settings
            .load()
            .as_ref()
            .and_then(|c| c.paged_miss_run_concurrency)
            .unwrap_or(self.paged_miss_run_concurrency)
    }

    fn maintenance_batch_limits(&self) -> (usize, usize) {
        let config = self.dynamic_settings.load();
        (
            config
                .as_ref()
                .and_then(|c| c.background_scan_batch_size)
                .unwrap_or(self.page_gc_config.scan_batch_size),
            config
                .as_ref()
                .and_then(|c| c.background_delete_batch_size)
                .unwrap_or(self.page_gc_config.delete_batch_size),
        )
    }

    /// Attach a per-namespace rate limiter. Without this the runtime admits every
    /// request (the limiter is disabled).
    pub fn with_rate_limiter(mut self, limiter: Arc<NamespaceRateLimiter>) -> Self {
        self.rate_limiter = limiter;
        self
    }

    /// The worker's per-namespace rate limiter.
    pub fn rate_limiter(&self) -> &NamespaceRateLimiter {
        &self.rate_limiter
    }

    pub(crate) fn apply_dynamic_settings(
        &self,
        next: &talon_core::dynamic_config::WorkerDynamicConfig,
    ) -> Result<(), String> {
        let policy = next.effective_rate_limits(self.rate_limiter.startup_policy());
        if !self.rate_limiter.has_policy(&policy) {
            self.rate_limiter
                .update(policy)
                .map_err(|error| error.to_string())?;
        }
        self.update_dynamic_settings(next.clone());
        Ok(())
    }

    /// Charge a read to the namespace selected for this runtime.
    pub(crate) fn admit_read(
        &self,
        bytes: u64,
    ) -> std::result::Result<(), crate::rate_limit::Throttled> {
        self.rate_limiter.admit(&self.namespace, bytes)
    }

    /// Pay one bounded slice of an observed GC candidate's deletion cost.
    async fn pay_gc_delete(&self, units: u64, paid: &mut u64) -> bool {
        if *paid == units {
            return true;
        }
        if let Some(budget) = &self.background_budget {
            *paid += budget.delete_slice(units - *paid).await;
        } else {
            *paid = units;
        }
        *paid == units
    }

    /// The paged L2 page size, or `None` when paged mode is off.
    fn paged_page_size(&self) -> Option<u32> {
        self.paged.as_ref().map(|p| p.page_size())
    }

    ///
    /// Requests carry a backend either directly in their [`ObjectId`] or in a
    /// namespace prefix (`s3`, `gcs`, or `az`). A worker has exactly one
    /// configured backend, so retaining that selection lets it reject a request
    /// routed to the wrong worker instead of addressing the same bucket/key on
    /// a different object store.
    pub fn with_backend_kind(mut self, backend: Backend) -> Self {
        self.configured_backend = Some(backend);
        self
    }

    /// Reject an operation routed to a worker for another object-store backend.
    fn ensure_configured_backend(&self, requested: Backend) -> anyhow::Result<()> {
        if let Some(configured) = self.configured_backend {
            if requested != configured {
                anyhow::bail!(
                    "request selects backend {requested}, but this worker is configured for \
                     {configured}; route the request to a {requested} worker"
                );
            }
        }
        Ok(())
    }

    /// Recovered credential scopes remain unavailable until a request binds their origin.
    fn backend(&self) -> anyhow::Result<&Arc<dyn BackendStore>> {
        self.backend
            .get()
            .ok_or_else(|| anyhow::anyhow!("credential scope has no bound backend"))
    }

    /// Validate the bucket before listing its contents.
    fn ensure_configured_bucket(&self, requested: Backend, bucket: &str) -> anyhow::Result<()> {
        self.ensure_configured_backend(requested)?;
        self.backend()?.validate_bucket(requested, bucket)?;
        Ok(())
    }

    /// Validate the complete object target before origin calls or cache access.
    fn ensure_configured_object(&self, object: &ObjectId) -> anyhow::Result<()> {
        self.ensure_configured_backend(object.backend)?;
        self.backend()?.validate_object(object)?;
        Ok(())
    }

    /// Override the resolved-version cache TTL (test hook).
    #[cfg(test)]
    fn with_version_ttl(mut self, ttl: Duration) -> Self {
        self.version_ttl = ttl;
        self
    }

    /// The block-aligned [`BlockId`] containing `offset` of `object` at a given
    /// object `version`.
    fn block_for(&self, object: &ObjectId, offset: u64, version: &Version) -> BlockId {
        let block_size = self.block_size as u64;
        let block_start = (offset / block_size) * block_size;
        BlockId::new(
            object.clone(),
            block_start,
            self.block_size,
            version.clone(),
        )
    }

    /// Serve `[offset, offset + len)`, spanning block boundaries as needed.
    ///
    /// A request whose range crosses one or more block boundaries is split into
    /// per-block reads (each a cache hit or a backend miss) and the pieces are
    /// stitched into one contiguous buffer.
    ///
    /// The object's real version (ETag/generation) is resolved via a backend
    /// `head()` and folded into every `BlockId`, so an overwrite at the source
    /// produces distinct keys and the stale cached block is no longer served
    /// (issue #119). A missing/empty version is refused rather than cached under
    /// a placeholder.
    ///
    /// The resolved version is cached per object with a short TTL so a warm read
    /// does not pay a `HEAD` per request, and it is carried as an `If-Match`
    /// precondition into the miss GET so an overwrite inside the TTL window is
    /// caught (`412` → [`Error::VersionMismatch`]) rather than silently commits
    /// newer bytes under the older version's key. On a mismatch the cache is
    /// invalidated and the request is retried once against the freshly-resolved
    /// version (issue #163).
    pub async fn serve_range(&self, request: &RangeRequest) -> anyhow::Result<bytes::Bytes> {
        self.ensure_configured_object(&request.object)?;
        if request.len == 0 {
            return Ok(bytes::Bytes::new());
        }
        // Resolve using the cache first; on a precondition failure (the object
        // was overwritten within the version-cache window) drop the stale entry
        // and retry once against a force-resolved version.
        let stat = self.resolve_object_stat(&request.object, false).await?;
        match self
            .serve_range_at(request, &stat.version, Some(stat.len))
            .await
        {
            Ok(bytes) => Ok(bytes),
            Err(error) if is_version_mismatch(&error) => {
                self.invalidate_version(&request.object);
                let stat = self.resolve_object_stat(&request.object, true).await?;
                self.serve_range_at(request, &stat.version, Some(stat.len))
                    .await
            }
            Err(error) => Err(error),
        }
    }

    /// Serve `[offset, offset + len)`, choosing a zero-copy `sendfile` path when
    /// the whole range lies within a single already-resident block.
    ///
    /// This is the preferred entry point for the data plane: for the common case
    /// (a sub-range read of a cached block) it returns a [`ServeOutcome::Sendfile`]
    /// carrying an open fd over the exact bytes, so the caller streams them with
    /// `sendfile(2)` without ever reading the block into user space or allocating
    /// (issue #179). A cache miss, a boundary-spanning read, or a lost open race
    /// falls back to [`ServeOutcome::Bytes`] via the existing in-memory path.
    ///
    /// Version resolution and the precondition retry mirror [`serve_range`](Self::serve_range):
    /// blocks are keyed by the resolved ETag, and a `412`/`VersionMismatch` inside
    /// the version-cache window re-resolves once (issues #119, #163).
    pub async fn serve(&self, request: &RangeRequest) -> anyhow::Result<ServeOutcome> {
        self.ensure_configured_object(&request.object)?;
        if request.len == 0 {
            return Ok(ServeOutcome::Bytes(bytes::Bytes::new()));
        }
        let stat = self.resolve_object_stat(&request.object, false).await?;
        match self.serve_at(request, &stat.version, Some(stat.len)).await {
            Ok(outcome) => Ok(outcome),
            Err(error) if is_version_mismatch(&error) => {
                self.invalidate_version(&request.object);
                let stat = self.resolve_object_stat(&request.object, true).await?;
                self.serve_at(request, &stat.version, Some(stat.len)).await
            }
            Err(error) => Err(error),
        }
    }

    /// Serve an origin-backed range pinned to the caller's exact source version.
    ///
    /// Unlike [`serve`](Self::serve), this path never switches to the current
    /// source version. A matching resident block remains readable; an origin
    /// miss is fetched with `version` as an `If-Match` precondition. The supplied
    /// total object length sizes pages without HEAD and never refreshes the
    /// current-version cache. A changed source propagates `VersionMismatch`.
    /// The reserved `__talon_unchecked__` token skips ETag matching only;
    /// metadata lookup, range validation and caching retain their usual behavior.
    pub async fn serve_versioned(
        &self,
        request: &RangeRequest,
        version: &Version,
        object_len: u64,
    ) -> anyhow::Result<ServeOutcome> {
        self.ensure_configured_object(&request.object)?;
        if version.0.trim().is_empty() {
            anyhow::bail!("version-pinned range request has an empty source version");
        }
        let end = request
            .offset
            .checked_add(request.len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;
        if end > object_len {
            anyhow::bail!("version-pinned range exceeds supplied object length");
        }
        if request.len == 0 {
            return Ok(ServeOutcome::Bytes(bytes::Bytes::new()));
        }
        self.serve_at(request, version, Some(object_len)).await
    }

    /// Require packed storage, using ordinary reads for objects smaller than 1 MiB.
    /// Larger objects cache precisely one versioned range without page rounding or L1 admission.
    pub async fn serve_exact(
        &self,
        request: &RangeRequest,
        version: &Version,
        object_len: u64,
    ) -> anyhow::Result<ServeOutcome> {
        self.ensure_configured_object(&request.object)?;
        anyhow::ensure!(
            request.len <= talon_core::MAX_EXACT_READ_LEN,
            "exact read exceeds 1 MiB"
        );
        anyhow::ensure!(
            !version.0.trim().is_empty(),
            "exact read requires a source version"
        );
        anyhow::ensure!(
            request
                .offset
                .checked_add(request.len)
                .is_some_and(|end| end <= object_len),
            "exact read exceeds supplied object length"
        );
        let small = self
            .small
            .as_ref()
            .ok_or_else(|| {
                anyhow::anyhow!("exact reads require small-object storage to be enabled")
            })?
            .clone();
        if request.len == 0 {
            return Ok(ServeOutcome::Bytes(bytes::Bytes::new()));
        }
        if object_len < talon_core::MAX_EXACT_READ_LEN {
            return self.serve_at(request, version, Some(object_len)).await;
        }
        let block = BlockId::new(
            request.object.clone(),
            request.offset,
            request.len as u32,
            version.clone(),
        );
        let unit = CacheUnit::ExactRange(block.clone());
        if let Some(handle) = small.get_range(&unit, 0, request.len).await? {
            self.record_l2_hit();
            return Ok(ServeOutcome::Sendfile(handle));
        }
        let runtime = self.clone();
        let request = request.clone();
        self.page_mutations
            .run(async move {
                let key = LoadKey::ExactRange(block.clone());
                loop {
                    if let Some(handle) = small.get_range(&unit, 0, request.len).await? {
                        runtime.record_l2_hit();
                        return Ok(ServeOutcome::Sendfile(handle));
                    }
                    let admission = runtime.inflight.admit_flight(key.clone());
                    let flight = match admission {
                        Err(flight) => flight,
                        Ok(_guard) => {
                            // The preceding leader may have published between lookup and admission.
                            if let Some(handle) = small.get_range(&unit, 0, request.len).await? {
                                runtime.record_l2_hit();
                                return Ok(ServeOutcome::Sendfile(handle));
                            }
                            runtime.metrics.record_cache_miss();
                            let started = Instant::now();
                            let fetched = origin_result(
                                runtime.backend()?.fetch_range_if_match(
                                    &request.object,
                                    request.offset,
                                    request.len,
                                    (block.version.as_str() != UNCHECKED_VERSION)
                                        .then_some(&block.version),
                                ),
                                anyhow::Error::new,
                            )
                            .await;
                            let bytes = match fetched {
                                Ok(bytes) => {
                                    runtime.metrics.record_backend_fetch_success(
                                        bytes.len() as u64,
                                        started.elapsed(),
                                    );
                                    bytes
                                }
                                Err(error) => {
                                    runtime
                                        .metrics
                                        .record_backend_fetch_error(started.elapsed());
                                    return Err(error);
                                }
                            };
                            anyhow::ensure!(
                                bytes.len() as u64 == request.len,
                                "short exact range fetch"
                            );
                            let state = runtime.page_lifecycle.block(&block);
                            let gate = state.lock().await;
                            small.put(&unit, bytes.clone()).await?;
                            small.track_access(&unit)?;
                            let _pin = runtime.lru.pin_guard(unit.clone());
                            drop(gate);
                            drop(state);
                            runtime.enforce_capacity().await;
                            return Ok(ServeOutcome::Bytes(bytes));
                        }
                    };
                    flight.wait().await;
                }
            })
            .await
    }

    /// Serve a versioned range only from resident cache state.
    ///
    /// Unlike [`serve`](Self::serve), this path neither resolves metadata nor
    /// fetches from `BackendStore`. A partially resident multi-block/page request is
    /// a complete miss; no prefix is returned.
    pub async fn serve_cached(&self, request: &CachedRangeRequest) -> anyhow::Result<bytes::Bytes> {
        self.ensure_configured_object(&request.object)?;
        if request.len == 0 {
            return Ok(bytes::Bytes::new());
        }
        if request.len > u64::from(MAX_PAYLOAD_LEN) {
            anyhow::bail!(
                "cache-only range length {} exceeds response frame limit {}",
                request.len,
                MAX_PAYLOAD_LEN
            );
        }
        let end = request
            .offset
            .checked_add(request.len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;
        let block_size = u64::from(self.block_size);
        let mut output = bytes::BytesMut::with_capacity(request.len as usize);
        let mut cursor = request.offset;
        while cursor < end {
            let block = self.block_for(&request.object, cursor, &request.version);
            let offset = cursor - block.offset;
            let take = (block.offset + block_size).min(end) - cursor;
            let Some(meta) = self.index.summary(&block) else {
                return Err(CacheMiss.into());
            };
            let piece = match meta.shape {
                BlockShape::Whole => self
                    .cached_block_range(&block, offset, take)
                    .await?
                    .ok_or(CacheMiss)?,
                BlockShape::Paged { page_size } => {
                    let available = available_range_len(meta.len, offset, take)?;
                    if available != take {
                        return Err(CacheMiss.into());
                    }
                    let mut piece = bytes::BytesMut::with_capacity(take as usize);
                    for page in touched_pages(offset, take, page_size) {
                        let page_start = u64::from(page.0) * u64::from(page_size);
                        let page_len = talon_core::page_len(meta.len, page_size, page);
                        let from = offset.max(page_start);
                        let to = (offset + take).min(page_start + page_len);
                        if to <= from {
                            continue;
                        }
                        let bytes = self
                            .cached_page(&block, page, meta.len)
                            .await?
                            .ok_or(CacheMiss)?;
                        piece.extend_from_slice(&slice(&bytes, from - page_start, to - from)?);
                    }
                    self.metrics.record_cache_hit();
                    piece.freeze()
                }
            };
            if piece.len() != take as usize {
                return Err(CacheMiss.into());
            }
            output.extend_from_slice(&piece);
            cursor += take;
        }
        debug_assert_eq!(request.len as usize, output.len());
        Ok(output.freeze())
    }

    /// The single-resolved-version body of [`serve`](Self::serve).
    ///
    /// Tries the zero-copy fast path: if the request lies within one block and
    /// that block is already resident, open an fd over the exact sub-range and
    /// return [`ServeOutcome::Sendfile`]. Anything else (miss, boundary span)
    /// falls through to [`serve_range_at`](Self::serve_range_at) and returns [`ServeOutcome::Bytes`].
    async fn serve_at(
        &self,
        request: &RangeRequest,
        version: &Version,
        object_len: Option<u64>,
    ) -> anyhow::Result<ServeOutcome> {
        let block_size = self.block_size as u64;
        let end = request
            .offset
            .checked_add(request.len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;
        let start_block = (request.offset / block_size) * block_size;

        // With L1 enabled, use the page-granular byte path. With L1 disabled,
        // preserve the whole-block L2 sendfile fast path.
        if end <= start_block + block_size {
            let block = self.block_for(&request.object, request.offset, version);
            let offset_in_block = request.offset - block.offset;
            let known_len = object_len.or_else(|| self.cached_object_len(&request.object, version));
            if let Some(size) = known_len.filter(|size| self.accepts_small(&block, *size)) {
                if let Some(small) = self.small.as_ref().filter(|_| !self.l1.is_enabled()) {
                    if let Some((loc, len)) = small
                        .read_location(&block, |len| {
                            available_range_len(len, offset_in_block, request.len)
                        })
                        .await?
                    {
                        let handle = loc.range(offset_in_block, len)?;
                        self.record_l2_hit();
                        return Ok(ServeOutcome::Sendfile(handle));
                    }
                }
                return Ok(ServeOutcome::Bytes(
                    self.small_object_range(
                        request,
                        &block,
                        offset_in_block,
                        request.len,
                        size,
                        false,
                    )
                    .await?,
                ));
            }
            // Paged mode: pages live in their own files, so a read spanning N
            // pages is N contiguous runs. Each run is still `sendfile`-able, so
            // serve the whole span zero-copy rather than stitching pages in
            // userspace.
            //
            // With L1 on, this is only safe when every covered page is already
            // L1-resident: the byte path is what admits pages into L1, and
            // sendfile never brings bytes through userspace to admit. Serving a
            // non-resident page here would silently stop populating L1.
            //
            // Size is deliberately not a factor. A per-request latency
            // benchmark makes sendfile look like a loss for small L1-resident
            // reads, but that only holds at concurrency 1: the copy competes
            // for memory bandwidth, so the byte path stops scaling while
            // sendfile keeps going. At 64 connections a 4 KiB straddling read
            // serves 40.5k rps zero-copy vs 21.9-38.8k copied, and the
            // zero-copy figure is far more stable run to run.
            if let Some(paged) = &self.paged {
                let page_size = u64::from(paged.page_size());
                let first = PageIndex((offset_in_block / page_size) as u32);
                let last = PageIndex(((offset_in_block + request.len - 1) / page_size) as u32);
                let l1_ok = !self.l1.is_enabled()
                    || (first.0..=last.0).all(|p| self.l1.contains_page(&block, PageIndex(p)));
                let state = (request.len > 0 && l1_ok)
                    .then(|| {
                        self.index
                            .page_reads_and_touch_at(&block, first, PageIndex(last.0 + 1))
                    })
                    .flatten();
                if let Some((disk_id, read)) = state {
                    match paged
                        .get_range_at(&block, disk_id, offset_in_block, request.len)
                        .await
                    {
                        Ok(handles) if !handles.is_empty() => {
                            let served: u64 = handles.iter().map(|h| h.len).sum();
                            // Only take the fast path when the handles cover the
                            // request exactly; a short cover means we raced an
                            // eviction, so fall through and re-fetch.
                            if served == request.len {
                                let now = self.page_access_time();
                                read.record_access_and_release(now);
                                self.metrics.record_l2_hit();
                                talon_telemetry::cache_tier("l2");
                                self.metrics.record_cache_hit();
                                tracing::debug!(
                                    block = %block,
                                    first_page = first.0,
                                    pages = handles.len(),
                                    tier = "l2",
                                    "HIT (sendfile)"
                                );
                                return Ok(if handles.len() == 1 {
                                    let mut handles = handles;
                                    ServeOutcome::Sendfile(handles.pop().expect("one handle"))
                                } else {
                                    ServeOutcome::SendfileMany(handles)
                                });
                            }
                        }
                        // Lost the race with page eviction, or an absent page;
                        // fall through to the byte path, which re-fetches.
                        Ok(_) | Err(_) => {}
                    }
                }
            }
            if self.l1.is_enabled() {
                return Ok(ServeOutcome::Bytes(
                    self.block_range_bytes(
                        request,
                        &block,
                        offset_in_block,
                        request.len,
                        object_len,
                    )
                    .await?,
                ));
            }
            if let Some(disk_id) = self.index.whole_and_touch(&block) {
                // Open an fd over exactly the requested window. This can fail if
                // the block was evicted between the presence check and the open
                // (a benign race); fall through to the byte path in that case.
                match self
                    .store
                    .get_range_at(&block, disk_id, offset_in_block, request.len)
                    .await
                {
                    // The whole-block store returns exactly one handle spanning
                    // the requested window.
                    Ok(mut handles) if handles.len() == 1 => {
                        let handle = handles.pop().expect("one handle");
                        self.record_l2_hit();
                        tracing::debug!(block = %block, tier = "l2", "HIT (sendfile)");
                        return Ok(ServeOutcome::Sendfile(handle));
                    }
                    Ok(_) | Err(_) => {
                        // Lost the race with eviction, or an unexpected multi-handle
                        // result; serve via the byte path (which re-fetches if
                        // still absent).
                    }
                }
            }

            return Ok(ServeOutcome::Bytes(
                self.block_range_bytes(request, &block, offset_in_block, request.len, object_len)
                    .await?,
            ));
        }

        // Fallback: miss or boundary-spanning read → in-memory bytes.
        let bytes = self.serve_range_at(request, version, object_len).await?;
        Ok(ServeOutcome::Bytes(bytes))
    }

    /// Serve `[offset, offset + len)` against an already-resolved `version`.
    ///
    async fn serve_range_at(
        &self,
        request: &RangeRequest,
        version: &Version,
        object_len: Option<u64>,
    ) -> anyhow::Result<bytes::Bytes> {
        let block_size = self.block_size as u64;
        let end = request
            .offset
            .checked_add(request.len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;

        // Fast path: the whole range lies within a single block. Keeps the
        // common case allocation-free (returns the per-block slice directly).
        let start_block = (request.offset / block_size) * block_size;
        if end <= start_block + block_size {
            let block = self.block_for(&request.object, request.offset, version);
            let offset_in_block = request.offset - block.offset;
            return self
                .block_range_bytes(request, &block, offset_in_block, request.len, object_len)
                .await;
        }

        // Slow path: stitch across blocks.
        let mut out = bytes::BytesMut::with_capacity(request.len as usize);
        let mut cursor = request.offset;
        while cursor < end {
            let block = self.block_for(&request.object, cursor, version);
            let offset_in_block = cursor - block.offset;
            let block_end = block.offset + block_size;
            let take = block_end.min(end) - cursor;
            let piece = self
                .block_range_bytes(request, &block, offset_in_block, take, object_len)
                .await?;
            // A block that returned fewer bytes than its share means the object
            // ends inside it; stop rather than silently returning a short read.
            let short = piece.len() < take as usize;
            out.extend_from_slice(&piece);
            if short {
                break;
            }
            cursor += take;
        }
        Ok(out.freeze())
    }

    /// List objects under a mount-relative prefix (#332).
    ///
    /// `prefix` is a namespace path like `az/container/dir`: the first segment
    /// selects the backend, the second the bucket/container, and the rest is a
    /// key prefix. Returned paths are in the same namespace, so a client can
    /// feed them straight back to `read`.
    ///
    /// Pages are drained here rather than exposed to the client: the control
    /// protocol has no cursor, and adding one would be a wire change. Object,
    /// page, and encoded-response limits bound the operation. Hitting any limit
    /// is an error: returning a partial success would mount an apparently
    /// healthy but incomplete namespace.
    pub async fn list_objects(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        let trimmed = prefix.trim_start_matches('/');
        let mut parts = trimmed.splitn(3, '/');
        let backend_prefix = parts.next().unwrap_or("");
        if backend_prefix.is_empty() {
            anyhow::bail!(
                "listing prefix must name a backend, e.g. `az/container/dir`; got {prefix:?}"
            );
        }
        let backend: Backend = backend_prefix.parse().map_err(|_| {
            anyhow::anyhow!("unknown backend {backend_prefix:?} in listing prefix {prefix:?}")
        })?;
        let bucket = parts.next().unwrap_or("");
        if bucket.is_empty() {
            anyhow::bail!(
                "listing prefix must name a bucket/container, e.g. `az/container`; got {prefix:?}"
            );
        }
        self.ensure_configured_bucket(backend, bucket)?;
        let key_prefix = parts.next().unwrap_or("");

        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for page_number in 1..=MAX_LIST_PAGES {
            let page = origin_result(
                self.backend()?
                    .list_objects(bucket, key_prefix, cursor.as_deref(), LIST_PAGE_SIZE),
                |error| anyhow::anyhow!("list {prefix}: {error}"),
            )
            .await?;

            let page_len = page.objects.len();
            let remaining = MAX_LIST_OBJECTS.saturating_sub(out.len());
            if page_len > remaining || (page_len == remaining && page.next.is_some()) {
                anyhow::bail!(
                    "listing {prefix:?} exceeds the 10,000-object control-response \
                     limit; narrow the namespace prefix"
                );
            }
            for object in page.objects {
                out.push((
                    format!("{}/{}/{}", backend.prefix(), bucket, object.key),
                    object.size,
                ));
            }

            ensure_listing_fits_control_frame(prefix, &out)?;

            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(out),
            }
            if page_number == MAX_LIST_PAGES {
                anyhow::bail!(
                    "listing {prefix:?} did not complete within {MAX_LIST_PAGES} backend pages; \
                     narrow the namespace prefix"
                );
            }
        }

        unreachable!("the bounded listing loop always returns or reports its limit")
    }

    /// Return an object's size and current version (#318).
    ///
    /// Backs the `StatObject` control message. A client needs the version
    /// before it can address any block, since blocks are keyed by it, so this
    /// is a prerequisite for reading rather than a convenience.
    ///
    /// The result is not cached beyond the version cache the read path already
    /// maintains: a size can change under an overwrite, and serving a stale one
    /// would make a client read past the end of the new object.
    pub async fn stat_object(&self, object: &ObjectId) -> anyhow::Result<talon_core::ObjectStat> {
        self.ensure_configured_object(object)?;
        let stat = origin_result(self.backend()?.head(object), |error| {
            anyhow::anyhow!("stat object (HEAD): {error}")
        })
        .await?;
        if stat.version.0.trim().is_empty() {
            anyhow::bail!(
                "backend returned no version/etag for {object}; a client cannot address blocks \
                 without one"
            );
        }
        // Reuse the read path's cache so a stat immediately followed by a read
        // does not pay a second HEAD.
        self.store_version(object, &stat.version, stat.len);
        Ok(stat)
    }

    /// Resolve the object's current version, refusing an empty/missing version
    /// rather than caching under a placeholder (#119).
    ///
    /// Returns a fresh cached value when one is within the TTL and `force` is
    /// false; otherwise issues a backend `head()`, caches the result, and
    /// returns it. `force` bypasses the cache (used after a precondition
    /// failure) so the retry always sees the newest version (#163).
    async fn resolve_object_stat(
        &self,
        object: &ObjectId,
        force: bool,
    ) -> anyhow::Result<ObjectStat> {
        talon_telemetry::observe("talon.version.resolve", "internal", async {
            if !force {
                if let Some(stat) = self.cached_object_stat(object) {
                    talon_telemetry::text("talon.version.source", "cache");
                    return Ok(stat);
                }
            }
            talon_telemetry::text(
                "talon.version.source",
                if force { "forced_head" } else { "head" },
            );
            let stat = origin_result(self.backend()?.head(object), |error| {
                anyhow::anyhow!("resolve object version (HEAD): {error}")
            })
            .await?;
            if stat.version.0.trim().is_empty() {
                anyhow::bail!(
                "backend returned no version/etag for {object}; refusing to cache without a version"
            );
            }
            self.store_version(object, &stat.version, stat.len);
            Ok(stat)
        })
        .await
    }

    /// Return a cached version for `object` if one is within the TTL.
    fn cached_version(&self, object: &ObjectId) -> Option<Version> {
        self.cached_object_stat(object).map(|stat| stat.version)
    }

    // Read version and length under one lock: a concurrent version refresh must
    // not change store selection for an already-resolved request.
    fn cached_object_stat(&self, object: &ObjectId) -> Option<ObjectStat> {
        let cache = self.version_cache.lock().unwrap();
        let entry = cache.get(object)?;
        if entry.resolved_at.elapsed() < self.version_ttl {
            Some(ObjectStat {
                version: entry.version.clone(),
                len: entry.object_len,
            })
        } else {
            None
        }
    }

    /// Total object length recorded alongside a cached version, if any.
    ///
    /// The paged path uses this to size the last (short) block of an object, so
    /// it never charges capacity for — or tries to read — pages past EOF.
    fn cached_object_len(&self, object: &ObjectId, version: &Version) -> Option<u64> {
        let cache = self.version_cache.lock().unwrap();
        let entry = cache.get(object)?;
        (entry.version == *version).then_some(entry.object_len)
    }

    /// Record a freshly-resolved version for `object`.
    fn store_version(&self, object: &ObjectId, version: &Version, object_len: u64) {
        self.version_cache.lock().unwrap().insert(
            object.clone(),
            CachedVersion {
                version: version.clone(),
                object_len,
                resolved_at: Instant::now(),
            },
        );
    }

    /// Drop any cached version for `object` (after a precondition failure).
    fn invalidate_version(&self, object: &ObjectId) {
        self.version_cache.lock().unwrap().remove(object);
    }

    /// Return one block-relative range, using L1 pages, then an aligned L2 read,
    /// then a whole-block origin fill.
    ///
    /// Concurrent misses for the same block are deduplicated: the first caller
    /// (the leader, holding an `InFlightGuard`) performs the backend fetch; the
    /// rest wait for it and then serve from the now-warm cache, so N concurrent
    /// misses trigger a single backend fetch instead of N (issue #113). The
    /// guard clears the in-flight marker on drop, so a cancelled or panicking
    /// leader can never orphan the key and hang the waiters (issue #162).
    async fn block_range_bytes(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
        object_len: Option<u64>,
    ) -> anyhow::Result<bytes::Bytes> {
        let known_len =
            object_len.or_else(|| self.cached_object_len(&request.object, &block.version));
        if let Some(size) = known_len.filter(|size| self.accepts_small(block, *size)) {
            return self
                .small_object_range(request, block, offset, len, size, false)
                .await;
        }
        if self.paged.is_some() {
            return self
                .paged_block_range(
                    request,
                    block,
                    offset,
                    len,
                    object_len.map(|size| {
                        size.saturating_sub(block.offset)
                            .min(u64::from(self.block_size))
                    }),
                )
                .await;
        }
        if let Some(bytes) = self.cached_block_range(block, offset, len).await? {
            return Ok(bytes);
        }

        self.metrics.record_cache_miss();
        self.load_block_range(request, block, offset, len).await
    }

    /// Small objects are fetched whole even for a range read. Never infer an
    /// object's size from the requested range length.
    async fn small_object_range(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
        object_len: u64,
        warm_only: bool,
    ) -> anyhow::Result<bytes::Bytes> {
        let len = available_range_len(object_len, offset, len)?;
        if warm_only && self.load_range_cached(block, 0, object_len, object_len) {
            return Ok(bytes::Bytes::new());
        }
        if !warm_only {
            if let Some(bytes) = self.cached_small_range(block, offset, len).await? {
                return Ok(bytes);
            }
        }
        let runtime = self.clone();
        let request = request.clone();
        let block = block.clone();
        self.page_mutations
            .run(async move {
                let key = LoadKey::Whole(block.clone());
                loop {
                    if warm_only && runtime.load_range_cached(&block, 0, object_len, object_len) {
                        return Ok(bytes::Bytes::new());
                    }
                    if !warm_only {
                        if let Some(bytes) = runtime.cached_small_range(&block, offset, len).await?
                        {
                            return Ok(bytes);
                        }
                    }
                    let admission = runtime.inflight.admit_flight(key.clone());
                    let flight = match admission {
                        Err(flight) => flight,
                        Ok(_guard) => {
                            runtime.metrics.record_cache_miss();
                            let started = Instant::now();
                            let result = origin_result(
                                runtime.backend()?.fetch_range_if_match(
                                    &request.object,
                                    0,
                                    object_len,
                                    (block.version.as_str() != UNCHECKED_VERSION)
                                        .then_some(&block.version),
                                ),
                                anyhow::Error::new,
                            )
                            .await;
                            let bytes = match result {
                                Ok(bytes) => {
                                    runtime.metrics.record_backend_fetch_success(
                                        bytes.len() as u64,
                                        started.elapsed(),
                                    );
                                    bytes
                                }
                                Err(e) => {
                                    runtime
                                        .metrics
                                        .record_backend_fetch_error(started.elapsed());
                                    return Err(e);
                                }
                            };
                            anyhow::ensure!(
                                bytes.len() as u64 == object_len,
                                "short small object fetch"
                            );
                            runtime.commit_cached_block(&block, bytes.clone()).await?;
                            if warm_only {
                                return Ok(bytes::Bytes::new());
                            }
                            return runtime.range_from_fetched(&block, bytes, offset, len);
                        }
                    };
                    flight.wait().await;
                }
            })
            .await
    }

    /// Serve a block-relative range in paged mode: L1, then per-page L2 files,
    /// then coalesced origin fetches for consecutive absent pages.
    ///
    /// Unlike the whole-block path this never materializes the full block: only
    /// the pages the read actually touches are fetched and committed, so a point
    /// query costs one page rather than 256 MiB of backend traffic and disk.
    async fn paged_block_range(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
        known_block_len: Option<u64>,
    ) -> anyhow::Result<bytes::Bytes> {
        self.paged_block_range_inner(request, block, offset, len, known_block_len, false)
            .await
    }

    async fn paged_block_range_inner(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
        known_block_len: Option<u64>,
        warm_only: bool,
    ) -> anyhow::Result<bytes::Bytes> {
        let page_size = self
            .paged_page_size()
            .ok_or_else(|| anyhow::anyhow!("paged read on a runtime without a paged store"))?;

        if let Some(size) = known_block_len
            .or_else(|| self.cached_object_len(&request.object, &block.version))
            .filter(|size| self.accepts_small(block, *size))
        {
            return self
                .small_object_range(request, block, offset, len, size, warm_only)
                .await;
        }

        // A write-through commits the whole block as one file (read-after-write
        // must hit). Serve such a block from the whole-block store rather than
        // re-fetching it a page at a time from the origin.
        if self.index.is_whole_and_touch(block) {
            if let Some(bytes) = self.cached_block_range(block, offset, len).await? {
                return Ok(bytes);
            }
        }

        // Sized reads and LOAD carry the exact block extent from their caller.
        // Keep that hint request-local: publishing it as the object's current version would
        // incorrectly affect unversioned reads and other blocks.
        let block_len = match known_block_len {
            Some(len) => len,
            None => self.block_len(&request.object, block).await?,
        };
        let len = available_range_len(block_len, offset, len)?;
        if len == 0 {
            return Ok(bytes::Bytes::new());
        }

        let pages = touched_pages(offset, len, page_size);
        let mut page_slots: Vec<Option<(bytes::Bytes, bool)>> = vec![None; pages.len()];
        let mut followers = Vec::new();
        let mut leader_runs = Vec::new();
        let mut leader_run = Vec::new();

        // Probe every page first. Consecutive misses for which this request owns
        // the page-level in-flight markers form one backend range fetch. A hit
        // or a page another request is already loading breaks the run: fetching
        // across either would redownload resident/in-flight data.
        for (slot, page) in pages.iter().copied().enumerate() {
            if let Some(bytes) = self.cached_page(block, page, block_len).await? {
                if !leader_run.is_empty() {
                    leader_runs.push(std::mem::take(&mut leader_run));
                }
                page_slots[slot] = Some((bytes, true));
                continue;
            }

            let key = LoadKey::Page(block.clone(), page);
            let admission = self.inflight.admit_flight(key);
            match admission {
                Ok(guard) => leader_run.push((slot, page, guard)),
                Err(flight) => {
                    if !leader_run.is_empty() {
                        leader_runs.push(std::mem::take(&mut leader_run));
                    }
                    followers.push((slot, page, flight));
                }
            }
        }
        if !leader_run.is_empty() {
            leader_runs.push(leader_run);
        }

        // Each run owns distinct page-level guards, so its backend fetch and
        // page commits can proceed independently. Keep a run's guards alive
        // until its commits complete, then release them so same-page followers
        // can use the cache. Drain all started runs even after an error: a
        // dropped future can otherwise release its guards while an already
        // spawned blocking page write is still finishing.
        let mut leader_runs = leader_runs.into_iter();
        let mut pending = FuturesUnordered::new();
        let mut first_error = None;
        loop {
            while pending.len() < self.current_paged_miss_run_concurrency() {
                let Some(leader_run) = leader_runs.next() else {
                    break;
                };
                pending.push(async move {
                    let run_pages: Vec<_> = leader_run.iter().map(|(_, page, _)| *page).collect();
                    let fetched = self
                        .fetch_and_commit_pages(
                            request, block, &run_pages, block_len, true, warm_only,
                        )
                        .await;
                    (leader_run, fetched)
                });
            }

            let Some((leader_run, result)) = pending.next().await else {
                break;
            };
            match result {
                Ok(fetched) => {
                    debug_assert_eq!(leader_run.len(), fetched.len());
                    for ((slot, _, _), bytes) in leader_run.iter().zip(fetched) {
                        page_slots[*slot] = Some((bytes, false));
                    }
                }
                Err(error) if first_error.is_none() => first_error = Some(error),
                Err(_) => {}
            }
            drop(leader_run);
        }
        if let Some(error) = first_error {
            return Err(error);
        }

        // A follower never joins the leader's request, but it still preserves
        // the existing same-page de-duplication behavior. If its leader failed,
        // retry that page directly, just as the prior per-page path did.
        for (slot, page, flight) in followers {
            flight.wait().await;
            let entry = match self.cached_page(block, page, block_len).await? {
                Some(bytes) => (bytes, true),
                None => (
                    self.fetch_and_commit_page(request, block, page, block_len)
                        .await?,
                    false,
                ),
            };
            page_slots[slot] = Some(entry);
        }

        if warm_only {
            if page_slots
                .iter()
                .all(|slot| matches!(slot, Some((_, true))))
            {
                self.metrics.record_cache_hit();
            } else {
                self.metrics.record_cache_miss();
            }
            return Ok(bytes::Bytes::new());
        }
        let mut out = bytes::BytesMut::with_capacity(len as usize);
        let mut hit_all = true;
        for (slot, page) in pages.into_iter().enumerate() {
            let page_start = u64::from(page.0) * u64::from(page_size);
            let page_bytes_len = talon_core::page_len(block_len, page_size, page);
            // Intersect the requested window with this page's span.
            let from = offset.max(page_start);
            let to = (offset + len).min(page_start + page_bytes_len);
            if to <= from {
                continue;
            }
            let (page_bytes, hit) = page_slots[slot]
                .take()
                .expect("every touched page was resolved before stitching");
            hit_all &= hit;
            out.extend_from_slice(&slice(&page_bytes, from - page_start, to - from)?);
        }
        if hit_all {
            self.metrics.record_cache_hit();
        } else {
            self.metrics.record_cache_miss();
        }
        Ok(out.freeze())
    }

    /// Checkpoint-enabled runtimes track ages even while TTI collection is off.
    fn page_access_time(&self) -> Option<u64> {
        self.page_lifecycle
            .tracks_access()
            .then(|| self.page_clock.now())
    }

    /// Return a page from L1 or the on-disk page file, promoting L2 hits to L1.
    async fn cached_page(
        &self,
        block: &BlockId,
        page: PageIndex,
        block_len: u64,
    ) -> anyhow::Result<Option<bytes::Bytes>> {
        let Some((disk_id, access)) =
            self.index
                .page_reads_and_touch_at(block, page, PageIndex(page.0 + 1))
        else {
            return Ok(None);
        };
        if self.l1.is_enabled() {
            if let Some(bytes) = self.l1.get_page(block, page) {
                self.metrics.record_l1_hit();
                talon_telemetry::cache_tier("l1");
                access.record_access_and_release(self.page_access_time());
                tracing::debug!(block = %block, page = page.0, tier = "l1", "HIT");
                return Ok(Some(bytes));
            }
            self.metrics.record_l1_miss();
        }
        let paged = self.paged.as_ref().expect("paged store");
        let len = talon_core::page_len(block_len, paged.page_size(), page);
        match paged.get_page_bytes_at(block, disk_id, page, len).await {
            Ok(bytes) => {
                self.metrics.record_l2_hit();
                talon_telemetry::cache_tier("l2");
                tracing::debug!(block = %block, page = page.0, tier = "l2", "HIT");
                if self.l1.is_enabled() {
                    self.admit_l1_page(block, page, bytes.clone());
                }
                // Keep read ownership through L1 admission so GC cannot remove
                // the page just before we publish an otherwise stale L1 entry.
                access.record_access_and_release(self.page_access_time());
                Ok(Some(bytes))
            }
            Err(Error::NotFound(_)) => {
                // Index said present but the file is gone — an eviction race.
                // Drop the stale bit so the miss path re-fetches it.
                // Do not clear metadata after an asynchronous read: a concurrent
                // same-key commit may have repaired the file. Commit/GC owns cleanup.
                self.metrics.record_l2_miss();
                Ok(None)
            }
            Err(error) => Err(anyhow::anyhow!("read cached page: {error}")),
        }
    }

    /// Fetch one page from the origin and commit it as a per-page file.
    async fn fetch_and_commit_page(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        page: PageIndex,
        block_len: u64,
    ) -> anyhow::Result<bytes::Bytes> {
        let mut pages = self
            .fetch_and_commit_pages(request, block, &[page], block_len, false, false)
            .await?;
        Ok(pages
            .pop()
            .expect("one requested page yields one fetched page"))
    }

    /// Fetch one consecutive run of pages in a single backend range request and
    /// commit each returned page independently to the paged cache.
    async fn fetch_and_commit_pages(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        pages: &[PageIndex],
        block_len: u64,
        owns_flight: bool,
        warm_only: bool,
    ) -> anyhow::Result<Vec<bytes::Bytes>> {
        talon_telemetry::observe("talon.refill", "internal", async {
            talon_telemetry::cache_tier("origin");
            talon_telemetry::text("talon.refill.form", "paged");
            if owns_flight && talon_telemetry::is_recording() {
                for page in pages {
                    self.inflight
                        .bind_trace(&LoadKey::Page(block.clone(), *page));
                }
                talon_telemetry::record("talon.refill.pages", pages.len() as u64);
            }
            debug_assert!(!pages.is_empty());
            debug_assert!(
                pages
                    .windows(2)
                    .all(|pair| pair[1].0 == pair[0].0.saturating_add(1)),
                "page fetch runs must be consecutive"
            );
            let page_size = self.paged_page_size().expect("paged store");
            let first = pages[0];
            let last = *pages.last().expect("non-empty page run");
            let page_start = u64::from(first.0) * u64::from(page_size);
            let last_start = u64::from(last.0) * u64::from(page_size);
            let want = last_start
                .checked_add(talon_core::page_len(block_len, page_size, last))
                .and_then(|end| end.checked_sub(page_start))
                .ok_or_else(|| anyhow::anyhow!("paged backend range overflows u64"))?;
            tracing::info!(
                req = talon_backend::http::worker_request_id().map(tracing::field::display),
                block_offset = block.offset,
                first_page = first.0,
                last_page = last.0,
                bytes = want,
                "MISS -> backend page fetch"
            );
            talon_telemetry::record("talon.range.offset", block.offset + page_start);
            talon_telemetry::record("talon.range.length", want);
            let started = Instant::now();
            // Same If-Match precondition as the whole-block path: an overwrite
            // between version resolution and this GET must be rejected rather than
            // committing newer bytes under the older version's key (issue #163).
            let fetched = talon_telemetry::observe(
                "talon.origin.fetch",
                "internal",
                talon_uring::Download::capture(
                    self.paged.as_ref().and_then(|p| p.direct_alignment()),
                    origin_result(
                        self.backend()?.fetch_range_if_match(
                            &request.object,
                            block.offset + page_start,
                            want,
                            (block.version.as_str() != UNCHECKED_VERSION).then_some(&block.version),
                        ),
                        anyhow::Error::new,
                    ),
                ),
            )
            .await;
            let bytes = match fetched {
                Ok(bytes) => {
                    self.metrics
                        .record_backend_fetch_success(bytes.len() as u64, started.elapsed());
                    bytes
                }
                Err(error) => {
                    self.metrics.record_backend_fetch_error(started.elapsed());
                    return Err(error);
                }
            };

            let expected = usize::try_from(want).map_err(|_| {
                anyhow::anyhow!("paged backend range is too large for this platform")
            })?;
            if bytes.len() != expected {
                anyhow::bail!(
                    "backend returned {} bytes for paged range of {} bytes",
                    bytes.len(),
                    want
                );
            }

            talon_telemetry::record("talon.origin.validated_bytes", bytes.len() as u64);
            talon_telemetry::observe("talon.cache.commit", "internal", async {
                let mut committed = Vec::with_capacity(pages.len());
                let mut cursor = 0_usize;
                let mut writes = FuturesUnordered::new();
                let mut first_error = None;
                for page in pages {
                    let page_len =
                        usize::try_from(talon_core::page_len(block_len, page_size, *page))
                            .map_err(|_| {
                                anyhow::anyhow!("page length is too large for this platform")
                            })?;
                    let end = cursor
                        .checked_add(page_len)
                        .ok_or_else(|| anyhow::anyhow!("paged response offset overflows usize"))?;
                    let page_bytes = bytes.slice(cursor..end);
                    if warm_only {
                        writes.push(self.commit_fetched_page_inner(
                            block,
                            *page,
                            block_len,
                            page_bytes.clone(),
                            true,
                        ));
                        // Bound write-task metadata independently of payload bytes.
                        if writes.len() == 32 {
                            if let Some(Err(error)) = writes.next().await {
                                first_error.get_or_insert(error);
                            }
                        }
                    } else {
                        self.commit_fetched_page(block, *page, block_len, page_bytes.clone())
                            .await?;
                    }
                    if !warm_only {
                        talon_telemetry::record("talon.cache.committed_bytes", end as u64);
                    }
                    committed.push(page_bytes.into_bytes());
                    cursor = end;
                }
                // LOAD pages are disjoint leaders. Drain all writes before releasing
                // the range reservation or its page-level in-flight guards.
                while let Some(result) = writes.next().await {
                    if let Err(error) = result {
                        first_error.get_or_insert(error);
                    }
                }
                if let Some(error) = first_error {
                    return Err(error);
                }
                talon_telemetry::record("talon.cache.committed_bytes", cursor as u64);
                debug_assert_eq!(cursor, bytes.len());
                Ok(committed)
            })
            .await
        })
        .await
    }

    /// Commit one fetched page and update its L1/L2 residency bookkeeping.
    async fn commit_fetched_page(
        &self,
        block: &BlockId,
        page: PageIndex,
        block_len: u64,
        bytes: impl Into<talon_uring::Payload>,
    ) -> anyhow::Result<()> {
        self.commit_fetched_page_inner(block, page, block_len, bytes.into(), false)
            .await
    }

    async fn commit_fetched_page_inner(
        &self,
        block: &BlockId,
        page: PageIndex,
        block_len: u64,
        bytes: talon_uring::Payload,
        warm_only: bool,
    ) -> anyhow::Result<()> {
        let runtime = self.clone();
        let id = block.clone();
        let operation = talon_telemetry::Operation::new(
            "talon.cache.page_commit",
            "internal",
            talon_telemetry::TraceParent::Inherit,
        );
        self.page_mutations
            .run(async move {
                let result = operation
                    .scope(async move {
                        let state = runtime.page_lifecycle.block(&id);
                        let _gate = if warm_only {
                            state.lock_page_fill().await
                        } else {
                            state.lock().await
                        };
                        if runtime
                            .small
                            .as_ref()
                            .is_some_and(|small| small.contains(&id))
                        {
                            anyhow::bail!(
                                "page admission conflicts with small store residency for {id}"
                            );
                        }
                        if matches!(
                            runtime.index.summary(&id).map(|m| m.shape),
                            Some(BlockShape::Whole)
                        ) {
                            return Ok::<_, anyhow::Error>(());
                        }
                        let paged = runtime.paged.as_ref().expect("paged store").clone();
                        let publishes = paged.publishes_to(&runtime.index);
                        anyhow::ensure!(
                            publishes || !paged.journaled() || !runtime.index.uses_catalog(),
                            "paged store and runtime have different catalogs"
                        );
                        // A standalone attachment owns only the pages it publishes.
                        // Keep existing journal-owned geometry intact.
                        if !paged.journaled() && runtime.index.has_journaled_pages(&id) {
                            return Ok(());
                        }
                        let value = bytes.clone();
                        let (allocated, disk_id) = paged
                            .commit_page_payload(&id, page, block_len, value)
                            .await?;
                        if !publishes {
                            runtime.index.publish_page(
                                &id,
                                page,
                                paged.page_size(),
                                block_len,
                                allocated,
                                disk_id,
                            );
                        }
                        let now = runtime.page_access_time();
                        let (_read, _pin) = if runtime.index.uses_catalog() {
                            state.pin_catalog_fill(page, now)
                        } else {
                            state.register(page, now, now.unwrap_or_default(), true);
                            (
                                state.acquire(page),
                                runtime.lru.pin_guard(CacheUnit::Page(id.clone(), page)),
                            )
                        };
                        if !warm_only && runtime.l1.is_enabled() {
                            runtime.admit_l1_page(&id, page, bytes.into_bytes());
                        }
                        // Keep pressure handling owned by the worker too: cancellation
                        // must not leave a completed admission above capacity.
                        drop(_gate);
                        let superseded = runtime.lru.superseded_candidates(&id);
                        runtime.unlink_units(superseded, 2).await;
                        runtime.enforce_capacity().await;
                        Ok::<_, anyhow::Error>(())
                    })
                    .await;
                operation.outcome(if result.is_ok() { "success" } else { "error" });
                result
            })
            .await?;
        tracing::trace!(block = %block, page = page.0, "committed page");
        Ok(())
    }

    /// Admit one page into L1, recording admissions and evictions.
    fn admit_l1_page(&self, block: &BlockId, page: PageIndex, bytes: bytes::Bytes) {
        match self.l1.insert_page(block.clone(), page, bytes) {
            MemoryInsert::Inserted { evicted } => {
                self.metrics.record_l1_admission();
                for victim in evicted {
                    self.metrics.record_l1_eviction();
                    tracing::debug!(
                        block = %victim.block,
                        page = victim.page.0,
                        tier = "l1",
                        "evicted page"
                    );
                }
                self.refresh_l1_metrics();
            }
            MemoryInsert::Disabled | MemoryInsert::TooLarge => {}
        }
    }

    /// The logical byte length of `block` — `block_size`, except for an object's
    /// last block, which is short.
    ///
    /// Use the block index first, then the cached object length for this version.
    /// Fetch fresh metadata only when both are absent.
    async fn block_len(&self, object: &ObjectId, block: &BlockId) -> anyhow::Result<u64> {
        let block_size = self.block_size as u64;
        if let Some(meta) = self.index.summary(block) {
            return Ok(meta.len);
        }
        let object_len = match self.cached_object_len(object, &block.version) {
            Some(len) => len,
            None => {
                let stat = origin_result(self.backend()?.head(object), |error| {
                    anyhow::anyhow!("resolve object length (HEAD): {error}")
                })
                .await?;
                if block.version.as_str() != UNCHECKED_VERSION && stat.version != block.version {
                    return Err(Error::VersionMismatch {
                        expected: block.version.0.clone(),
                        found: stat.version.0,
                    }
                    .into());
                }
                self.store_version(object, &stat.version, stat.len);
                stat.len
            }
        };
        Ok(object_len.saturating_sub(block.offset).min(block_size))
    }

    /// Load one block after both L1 and L2 have missed.
    async fn load_block_range(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<bytes::Bytes> {
        let key = LoadKey::Whole(block.clone());
        let admission = self.inflight.admit_flight(key.clone());
        match admission {
            Ok(guard) => {
                // Leader: fetch and commit; the guard wakes waiters on drop
                // (including on cancellation/panic).
                let result = self.fetch_and_commit(request, block, true).await;
                drop(guard);
                let bytes = result?;
                self.range_from_fetched(block, bytes, offset, len)
            }
            Err(flight) => {
                // A peer is already fetching this block; wait for it and serve
                // from cache rather than issuing a duplicate backend fetch.
                flight.wait().await;
                if let Some(bytes) = self.cached_block_range(block, offset, len).await? {
                    return Ok(bytes);
                }
                // The leader's load failed (marker cleared, block still absent).
                // Try to become the leader ourselves.
                let admission = self.inflight.admit_flight(key.clone());
                match admission {
                    Ok(guard) => {
                        let result = self.fetch_and_commit(request, block, true).await;
                        drop(guard);
                        let bytes = result?;
                        self.range_from_fetched(block, bytes, offset, len)
                    }
                    Err(flight) => {
                        // Another peer already restarted the load; wait once
                        // more, then, if still absent, fetch without holding
                        // admission to avoid an unbounded wait loop.
                        flight.wait().await;
                        if let Some(bytes) = self.cached_block_range(block, offset, len).await? {
                            return Ok(bytes);
                        }
                        let bytes = self.fetch_and_commit(request, block, false).await?;
                        self.range_from_fetched(block, bytes, offset, len)
                    }
                }
            }
        }
    }

    /// Return a block range from the local cache if its L2 parent is resident.
    async fn cached_block_range(
        &self,
        block: &BlockId,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<Option<bytes::Bytes>> {
        let Some(meta) = self.index.summary_and_touch(block) else {
            if self.l1.is_enabled() {
                self.metrics.record_l1_miss();
            }
            self.metrics.record_l2_miss();
            return Ok(None);
        };
        if !matches!(meta.shape, BlockShape::Whole) {
            self.metrics.record_l2_miss();
            return Ok(None);
        }
        let disk_id = meta.disk_id;
        let len = available_range_len(meta.len, offset, len)?;
        if self.l1.is_enabled() {
            match self.l1.get_range(block, offset, len) {
                Some(bytes) => {
                    self.metrics.record_l1_hit();
                    talon_telemetry::cache_tier("l1");
                    self.metrics.record_cache_hit();
                    tracing::debug!(block = %block, offset, len, tier = "l1", "HIT");
                    return Ok(Some(bytes));
                }
                None => {
                    self.metrics.record_l1_miss();
                }
            }
        }

        self.record_l2_hit();
        tracing::debug!(block = %block, offset, len, tier = "l2", "HIT");
        if !self.l1.is_enabled() {
            let bytes = match self
                .store
                .get_range_bytes_at(block, disk_id, offset, len)
                .await
            {
                Ok(bytes) => bytes,
                Err(Error::NotFound(_)) => {
                    self.forget_missing_l2_parent(block, disk_id).await?;
                    return Ok(None);
                }
                Err(error) => {
                    return Err(anyhow::anyhow!("read committed block range: {error}"));
                }
            };
            return Ok(Some(bytes));
        }

        let (page_start, page_len) = self.page_window(offset, len, meta.len)?;
        let pages = match self
            .store
            .get_range_bytes_at(block, disk_id, page_start, page_len)
            .await
        {
            Ok(bytes) => bytes,
            Err(Error::NotFound(_)) => {
                self.forget_missing_l2_parent(block, disk_id).await?;
                return Ok(None);
            }
            Err(error) => return Err(anyhow::anyhow!("read committed L2 pages: {error}")),
        };
        self.admit_l1_pages(block, page_start, pages.clone());
        Ok(Some(slice(&pages, offset - page_start, len)?))
    }

    fn accepts_small(&self, id: &BlockId, len: u64) -> bool {
        self.small
            .as_ref()
            .is_some_and(|small| small.accepts(id, len))
    }

    /// Management scans include each store's own residency directory. This is
    /// never a substitute for the locator lookup used by the read path.
    #[cfg(test)]
    fn contains_block(&self, block: &BlockId) -> bool {
        self.small
            .as_ref()
            .is_some_and(|s| s.contains(block) || s.contains(&CacheUnit::ExactRange(block.clone())))
            || self.index.summary(block).is_some()
    }

    async fn cached_small_range(
        &self,
        block: &BlockId,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<Option<bytes::Bytes>> {
        let Some(small) = self.small.as_ref() else {
            return Ok(None);
        };
        if self.l1.is_enabled() {
            let Some(len) = small.touch_entry(block, |payload_len| {
                available_range_len(payload_len, offset, len)
            })?
            else {
                return Ok(None);
            };
            if let Some(bytes) = self.l1.get_range(block, offset, len) {
                self.metrics.record_l1_hit();
                talon_telemetry::cache_tier("l1");
                self.metrics.record_cache_hit();
                return Ok(Some(bytes));
            }
            self.metrics.record_l1_miss();
        }
        let Some((loc, len)) = small
            .read_location(block, |payload_len| {
                available_range_len(payload_len, offset, len)
            })
            .await?
        else {
            return Ok(None);
        };
        self.record_l2_hit();
        let bytes = loc.read().await?;
        self.range_from_fetched(block, bytes, offset, len).map(Some)
    }

    async fn delete_whole(&self, block: &BlockId) -> talon_core::Result<()> {
        if let Some(small) = self.small.as_ref().filter(|s| s.contains(block)) {
            small.delete(block).await?;
            return Ok(());
        }
        self.store.delete(block).await
    }

    /// Drop stale metadata after an index-hit/file-miss eviction race.
    async fn forget_missing_l2_parent(
        &self,
        block: &BlockId,
        disk_id: Option<DiskId>,
    ) -> talon_core::Result<()> {
        let runtime = self.clone();
        let id = block.clone();
        self.page_mutations
            .run(async move {
                let state = runtime.page_lifecycle.block(&id);
                let gate = state.lock().await;
                let removed = if runtime.index.whole_and_touch(&id) != Some(disk_id) {
                    Ok(false)
                } else if runtime.index.uses_catalog() {
                    runtime.store.retire_if_missing(&id, disk_id).await
                } else {
                    runtime.store.contains(&id).await.map(|present| {
                        if !present {
                            runtime.index.remove(&id);
                        }
                        !present
                    })
                };
                if let Ok(true) = removed {
                    runtime.invalidate_l1(&id);
                    runtime.lru.remove(&CacheUnit::Whole(id.clone()));
                    tracing::debug!(block = %id, "discarded stale L2 index entry after file miss");
                }
                drop(gate);
                drop(state);
                removed.map(|_| ())
            })
            .await
    }

    /// Record an L2 hit. The preceding index lookup already marks recency.
    fn record_l2_hit(&self) {
        self.metrics.record_l2_hit();
        talon_telemetry::cache_tier("l2");
        self.metrics.record_cache_hit();
    }

    fn page_window(&self, offset: u64, len: u64, block_len: u64) -> anyhow::Result<(u64, u64)> {
        if len == 0 {
            return Ok((offset, 0));
        }
        let page_size = self.l1.page_size_bytes();
        let end = offset
            .checked_add(len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;
        let start = (offset / page_size) * page_size;
        let aligned_end = end
            .div_ceil(page_size)
            .saturating_mul(page_size)
            .min(block_len);
        Ok((start, aligned_end.saturating_sub(start)))
    }

    /// Split an aligned byte window into pages and publish L1 residency changes.
    fn admit_l1_pages(&self, block: &BlockId, start: u64, bytes: bytes::Bytes) {
        self.admit_l1_pages_inner(block, start, bytes, false);
    }

    fn admit_l1_pages_inner(&self, block: &BlockId, start: u64, bytes: bytes::Bytes, detach: bool) {
        if !self.l1.is_enabled() || bytes.is_empty() {
            return;
        }
        let page_size = self.l1.page_size_bytes();
        debug_assert_eq!(start % page_size, 0);
        let first_page = start / page_size;
        let mut chunk_start = 0_usize;
        let Ok(page_size_usize) = usize::try_from(page_size) else {
            return;
        };
        let mut relative = 0_u64;
        while chunk_start < bytes.len() {
            let chunk_end = (chunk_start + page_size_usize).min(bytes.len());
            let page_number = first_page + relative;
            let Ok(page_number) = u32::try_from(page_number) else {
                break;
            };
            match self.l1.insert_page(
                block.clone(),
                PageIndex(page_number),
                if detach {
                    // Packed reads validate the entire object. Each cached page
                    // must own only the bytes charged to that page, even after
                    // its siblings are evicted.
                    bytes::Bytes::copy_from_slice(&bytes[chunk_start..chunk_end])
                } else {
                    bytes.slice(chunk_start..chunk_end)
                },
            ) {
                MemoryInsert::Inserted { evicted } => {
                    self.metrics.record_l1_admission();
                    for victim in evicted {
                        self.metrics.record_l1_eviction();
                        tracing::debug!(
                            block = %victim.block,
                            page = victim.page.0,
                            tier = "l1",
                            "evicted page"
                        );
                    }
                }
                MemoryInsert::Disabled | MemoryInsert::TooLarge => {}
            }
            chunk_start = chunk_end;
            relative += 1;
        }
        self.refresh_l1_metrics();
    }

    fn range_from_fetched(
        &self,
        block: &BlockId,
        bytes: bytes::Bytes,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<bytes::Bytes> {
        let len = available_range_len(bytes.len() as u64, offset, len)?;
        let packed = self.accepts_small(block, bytes.len() as u64);
        if self.l1.is_enabled() && len > 0 {
            let (page_start, page_len) = self.page_window(offset, len, bytes.len() as u64)?;
            let pages = slice(&bytes, page_start, page_len)?;
            self.admit_l1_pages_inner(block, page_start, pages, packed);
        }
        let requested = slice(&bytes, offset, len)?;
        if packed && len < bytes.len() as u64 {
            Ok(bytes::Bytes::copy_from_slice(&requested))
        } else {
            Ok(requested)
        }
    }

    fn invalidate_l1(&self, block: &BlockId) {
        if !self.l1.remove_block(block).is_empty() {
            self.refresh_l1_metrics();
        }
    }

    fn refresh_l1_metrics(&self) {
        let (pages, bytes) = self
            .registry()
            .map(|r| r.l1_budget.residency())
            .unwrap_or_else(|| (self.l1.len() as u64, self.l1.resident_bytes()));
        self.metrics.update_l1_residency(pages, bytes);
    }

    /// Fetch a block from the backend and commit it to the local cache.
    async fn fetch_and_commit(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        owns_flight: bool,
    ) -> anyhow::Result<bytes::Bytes> {
        talon_telemetry::observe("talon.refill", "internal", async {
            talon_telemetry::cache_tier("origin");
            talon_telemetry::text("talon.refill.form", "whole");
            talon_telemetry::record("talon.range.offset", block.offset);
            talon_telemetry::record("talon.range.length", self.block_size as u64);
            if owns_flight {
                self.inflight.bind_trace(&LoadKey::Whole(block.clone()));
            }
            tracing::info!(
                req = talon_backend::http::worker_request_id().map(tracing::field::display),
                block_offset = block.offset,
                "MISS -> backend fetch"
            );
            let started = Instant::now();
            // Carry the resolved version as an If-Match precondition so an overwrite
            // between version resolution and this GET is rejected (412) rather than
            // committing newer bytes under the older version's key (issue #163).
            let fetched = talon_telemetry::observe(
                "talon.origin.fetch",
                "internal",
                talon_uring::Download::capture(
                    self.store.direct_alignment(),
                    origin_result(
                        self.backend()?.fetch_range_if_match(
                            &request.object,
                            block.offset,
                            self.block_size as u64,
                            (block.version.as_str() != UNCHECKED_VERSION).then_some(&block.version),
                        ),
                        anyhow::Error::new,
                    ),
                ),
            )
            .await;
            let bytes = match fetched {
                Ok(bytes) => {
                    self.metrics
                        .record_backend_fetch_success(bytes.len() as u64, started.elapsed());
                    bytes
                }
                Err(error) => {
                    self.metrics.record_backend_fetch_error(started.elapsed());
                    return Err(error);
                }
            };

            talon_telemetry::record("talon.origin.validated_bytes", bytes.len() as u64);
            self.commit_cached_block(block, bytes.clone()).await?;
            Ok(bytes.into_bytes())
        })
        .await
    }

    async fn commit_cached_block(
        &self,
        block: &BlockId,
        bytes: impl Into<talon_uring::Payload>,
    ) -> anyhow::Result<()> {
        let bytes = bytes.into();
        let len = bytes.len() as u64;
        let runtime = self.clone();
        let id = block.clone();
        let operation = talon_telemetry::Operation::new(
            "talon.cache.commit",
            "internal",
            talon_telemetry::TraceParent::Inherit,
        );
        self.page_mutations
            .run(async move {
                let result = operation
                    .scope(async move {
                        let state = runtime.page_lifecycle.block(&id);
                        let gate = state.lock().await;
                        let independent = runtime.accepts_small(&id, len);
                        if independent && runtime.index.summary(&id).is_some() {
                            anyhow::bail!(
                                "small admission conflicts with ordinary store residency for {id}"
                            );
                        }
                        if !independent
                            && runtime
                                .small
                                .as_ref()
                                .is_some_and(|small| small.contains(&id))
                        {
                            anyhow::bail!(
                                "block admission conflicts with small store residency for {id}"
                            );
                        }
                        // Keep same-version paged residency and complete the admission
                        // even when the original requester stops waiting.
                        let paged = state.has_pages();
                        if paged {
                            drop(gate);
                            let size = runtime.paged_page_size().expect("paged state");
                            for (page, start) in (0..bytes.len()).step_by(size as usize).enumerate()
                            {
                                let end = (start + size as usize).min(bytes.len());
                                runtime
                                    .commit_fetched_page(
                                        &id,
                                        PageIndex(page as u32),
                                        len,
                                        bytes.slice(start..end),
                                    )
                                    .await?;
                            }
                            talon_telemetry::record("talon.cache.committed_bytes", len);
                            return Ok::<_, anyhow::Error>(());
                        }
                        let unit = CacheUnit::Whole(id.clone());
                        if independent {
                            runtime
                                .small
                                .as_ref()
                                .expect("small store enabled")
                                .put(&id, bytes.into_bytes())
                                .await?;
                            runtime.small.as_ref().unwrap().track_access(&id)?;
                        } else {
                            let (allocated, disk_id) =
                                runtime.store.put_payload(&id, bytes).await?;
                            if !runtime.index.uses_catalog() {
                                runtime.index.commit_allocated_at(
                                    BlockMeta {
                                        id: id.clone(),
                                        form: BlockForm::Whole,
                                        len,
                                    },
                                    Some(disk_id),
                                    [(None, allocated)],
                                );
                            }
                        }
                        talon_telemetry::record("talon.cache.committed_bytes", len);
                        // Pin before releasing the gate used by candidate validation.
                        let _pin = if !independent && runtime.index.uses_catalog() {
                            runtime
                                .index
                                .compact_pin_guard(&unit)
                                .map(crate::eviction::LruPin::compact)
                        } else {
                            runtime.lru.pin_guard(unit)
                        };
                        drop(gate);
                        drop(state);
                        let superseded = runtime.lru.superseded_candidates(&id);
                        runtime.unlink_units(superseded, 2).await;
                        runtime.enforce_capacity().await;
                        if !independent && !runtime.l1.remove_superseded(&id).is_empty() {
                            runtime.refresh_l1_metrics();
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await;
                operation.outcome(if result.is_ok() { "success" } else { "error" });
                result
            })
            .await?;
        tracing::info!(block = %block, bytes = len, "committed block");
        Ok(())
    }

    /// Validate a gateway cache admission before its raw body is read.
    pub fn validate_cached_block_admission(
        &self,
        request: &CachedBlockPutRequest,
    ) -> anyhow::Result<()> {
        self.ensure_configured_object(&request.block.object)?;
        let block_size = u64::from(self.block_size);
        if request.block.block_size != self.block_size {
            anyhow::bail!(
                "admission block size {} does not match worker block size {}",
                request.block.block_size,
                self.block_size
            );
        }
        if request.block.offset % block_size != 0 {
            anyhow::bail!(
                "admission block offset {} is not aligned",
                request.block.offset
            );
        }
        if request.block.offset >= request.object_len {
            anyhow::bail!(
                "admission block offset {} is outside object length {}",
                request.block.offset,
                request.object_len
            );
        }
        let expected = block_size.min(request.object_len - request.block.offset);
        if request.body_len != expected {
            anyhow::bail!(
                "admission body length {} does not match complete block length {}",
                request.body_len,
                expected
            );
        }
        Ok(())
    }

    /// Admit one complete versioned block without fetching from the backend.
    pub async fn admit_cached_block(
        &self,
        request: &CachedBlockPutRequest,
        body: bytes::Bytes,
    ) -> anyhow::Result<()> {
        self.validate_cached_block_admission(request)?;
        if body.len() as u64 != request.body_len {
            anyhow::bail!(
                "admission body length changed: expected {}, received {}",
                request.body_len,
                body.len()
            );
        }
        self.commit_cached_block(&request.block, body).await
    }

    /// Write a whole object through to the backend, then cache it (#226/#229).
    ///
    /// Uploads `body` to the origin (`backend.put`) and, on success, commits the
    /// bytes to the local cache under the version the store assigned, so an
    /// immediate read-after-write is a cache hit. If the backend PUT fails,
    /// nothing is cached and the error propagates — a failed write is never
    /// silently cached.
    ///
    /// v1 handles single-block objects (`body.len() <= block_size`); a larger
    /// object is rejected with a clear error (multi-block write is future work).
    /// Returns the committed version.
    pub async fn write_object(
        &self,
        object: &ObjectId,
        body: bytes::Bytes,
    ) -> anyhow::Result<Version> {
        self.ensure_configured_object(object)?;
        if body.len() as u64 > self.block_size as u64 {
            anyhow::bail!(
                "object {} is {} bytes; v1 write supports at most one block ({} bytes)",
                object.to_path(),
                body.len(),
                self.block_size
            );
        }
        // Write through to the origin first; the backend PUT is the durability
        // point. Only cache after it succeeds.
        let version = match self.backend()?.put(object, body.clone()).await {
            Ok(v) => {
                self.metrics.record_backend_write_success(body.len() as u64);
                v
            }
            Err(error) => {
                self.metrics.record_backend_write_error();
                return Err(error.into());
            }
        };
        // Refresh the version cache so a subsequent read resolves the new version
        // without a HEAD, and addresses the just-written block correctly (#163).
        self.store_version(object, &version, body.len() as u64);
        // Commit the written bytes to the local cache under the new version, so
        // read-after-write is a hit. Mirrors the miss-commit path.
        let block = self.block_for(object, 0, &version);
        let len = body.len() as u64;
        self.commit_cached_block(&block, body.clone()).await?;
        self.admit_l1_pages(&block, 0, body);
        tracing::info!(object = %object.to_path(), bytes = len, version = %version, "wrote object");
        Ok(version)
    }

    /// Write a staged file through to the backend with bounded memory.
    ///
    /// Small files retain the existing cache-populating path. Larger files are
    /// streamed to the origin and intentionally left out of the single-block
    /// cache; subsequent reads resolve the new version and load ranges normally.
    pub async fn write_object_file(
        &self,
        object: &ObjectId,
        path: &Path,
        len: u64,
    ) -> anyhow::Result<Version> {
        self.ensure_configured_object(object)?;
        if len <= self.block_size as u64 {
            let body = tokio::fs::read(path).await?;
            if body.len() as u64 != len {
                anyhow::bail!(
                    "staged object {} changed size: expected {len}, found {}",
                    object.to_path(),
                    body.len()
                );
            }
            return self.write_object(object, bytes::Bytes::from(body)).await;
        }
        let old_version = self.cached_version(object);
        let version = match self.backend()?.put_file(object, path, len).await {
            Ok(version) => {
                self.metrics.record_backend_write_success(len);
                version
            }
            Err(error) => {
                self.metrics.record_backend_write_error();
                return Err(error.into());
            }
        };
        if let Some(old_version) = old_version {
            let old_block = self.block_for(object, 0, &old_version);
            if !self.small.as_ref().is_some_and(|s| s.contains(&old_block)) {
                self.unlink_units(self.lru.block_candidates(&old_block), 2)
                    .await;
            }
        }
        self.store_version(object, &version, len);
        tracing::info!(
            object = %object.to_path(),
            bytes = len,
            version = %version,
            "streamed object"
        );
        Ok(version)
    }

    /// Maximum PUT body retained in memory and cached as one block.
    pub fn max_inline_write_bytes(&self) -> u64 {
        self.block_size as u64
    }

    /// Delete an object from the backend and evict it locally (#226/#229).
    ///
    /// Deletes at the origin (`backend.delete`, idempotent), then invalidates the
    /// cached version so a subsequent read re-resolves (and sees the object gone).
    /// Best-effort evicts the object's currently-cached block.
    pub async fn delete_object(&self, object: &ObjectId) -> anyhow::Result<()> {
        self.ensure_configured_object(object)?;
        match self.backend()?.delete(object).await {
            Ok(()) => self.metrics.record_backend_delete_success(),
            Err(error) => {
                self.metrics.record_backend_delete_error();
                return Err(error.into());
            }
        }
        // Evict the locally-cached block for the last-known version, if any, and
        // drop the cached version so the next read re-resolves.
        if let Some(version) = self.cached_version(object) {
            let block = self.block_for(object, 0, &version);
            self.unlink_units(self.lru.block_candidates(&block), 2)
                .await;
        }
        self.invalidate_version(object);
        tracing::info!(object = %object.to_path(), "deleted object");
        Ok(())
    }

    /// Evict the coldest unpinned blocks until resident bytes are back under the
    /// configured capacity, unlinking each evicted block's file and index entry.
    /// A `capacity_bytes` of `0` disables enforcement.
    async fn enforce_capacity(&self) {
        let capacity = self.capacity_bytes;
        if self.capacity_bytes == 0 {
            return;
        }
        if let Some(registry) = self.registry() {
            let mut workers = registry.snapshot();
            // Prefer reclaiming from the admitting namespace. Its new unit is
            // pinned until publication completes, so pressure must also be
            // able to reclaim idle units belonging to other namespaces.
            workers.sort_by_key(|worker| worker.namespace != self.namespace);
            for worker in &workers {
                let total: u64 = workers.iter().map(|worker| worker.resident_bytes()).sum();
                if total <= capacity {
                    break;
                }
                let target = Self::namespace_eviction_target(&workers, worker, capacity).await;
                worker.evict_to_target(target).await;
            }
        } else {
            self.evict_to_target(capacity).await;
        }
    }

    /// Capacity reclamation for foreground admissions, bounded by initial residency.
    async fn evict_to_target(&self, target: u64) {
        let mut phase = if self.small.as_ref().is_some() {
            Some(self.small_capacity_eviction.lock().await)
        } else {
            None
        };
        if let Some(phase) = phase.as_mut() {
            **phase = async_eviction::SmallCapacityPhase::Selecting {
                empty_scan_remaining: self.lru.len().saturating_mul(2),
            };
        }
        let budget = self.lru.len();
        let mut attempted = HashSet::new();
        // Finish victim selection before relocation. Previously one compaction
        // per bounded batch could repeatedly copy the same surviving payloads.
        while attempted.len() < budget && self.resident_bytes() > target {
            let missing = self
                .resident_bytes_after_small_reclaim()
                .await
                .saturating_sub(target);
            if missing == 0 {
                break;
            }
            let mut evicted = self
                .lru
                .candidates_to_fit(self.lru.total_bytes().saturating_sub(missing), &attempted);
            evicted.truncate(budget - attempted.len());
            if evicted.is_empty() {
                break;
            }
            attempted.extend(evicted.iter().map(|c| c.unit.clone()));
            self.unlink_units_to_target(evicted, 1, target).await;
        }
        if let Some(phase) = phase.as_mut() {
            **phase = async_eviction::SmallCapacityPhase::Reclaiming;
        }
        let segments = self
            .small
            .as_ref()
            .and_then(|s| s.stats().ok())
            .map_or(0, |s| s.segments);
        for _ in 0..segments.saturating_add(1) {
            if self.resident_bytes() <= target || self.small_readers_cover_excess(target) {
                break;
            }
            match self.reclaim_small_to_target(target, None).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    tracing::warn!(%error, "small object pressure reclamation failed");
                    break;
                }
            }
        }
        if let Some(phase) = phase.as_mut() {
            **phase = async_eviction::SmallCapacityPhase::Idle;
        }
    }

    async fn namespace_eviction_target(
        workers: &[Arc<Self>],
        namespace: &Self,
        capacity: u64,
    ) -> u64 {
        let peers = workers
            .iter()
            .filter(|worker| !std::ptr::eq(worker.as_ref(), namespace));
        let mut target = capacity;
        for worker in peers.clone() {
            if let Some(small) = &worker.small {
                let usage = small.capacity_usage().await;
                target = target
                    .saturating_sub(usage.allocated_bytes.saturating_sub(usage.reclaim_credit));
            }
        }

        // Earlier peers can release indexed bytes while a later scan waits.
        // Use the same post-scan index samples for the target and physical cap.
        let mut peer_physical = 0u64;
        for worker in peers {
            let indexed = worker.index.resident_bytes();
            target = target.saturating_sub(indexed);
            let small = worker
                .small
                .as_ref()
                .and_then(|s| s.stats().ok())
                .map_or(0, |s| s.allocated_bytes);
            peer_physical = peer_physical.saturating_add(indexed).saturating_add(small);
        }
        let local = namespace.resident_bytes();
        let physical_excess = peer_physical.saturating_add(local).saturating_sub(capacity);
        target.max(local.saturating_sub(physical_excess))
    }

    async fn resident_bytes_after_small_reclaim(&self) -> u64 {
        let indexed = self.index.resident_bytes();
        match self.small.as_ref() {
            Some(small) => {
                let usage = small.capacity_usage().await;
                indexed
                    .saturating_add(usage.allocated_bytes)
                    .saturating_sub(usage.reclaim_credit)
            }
            None => indexed,
        }
    }

    async fn checkpoint_small_access(&self, stop: Option<&tokio::sync::watch::Receiver<bool>>) {
        if let Some(small) = self.small.as_ref() {
            if let Err(error) = small
                .checkpoint_access(self.background_budget.clone(), stop)
                .await
            {
                if error.kind() != std::io::ErrorKind::Interrupted
                    || !stop.is_some_and(|stop| *stop.borrow())
                {
                    tracing::warn!(%error, "small object access checkpoint failed");
                }
            }
        }
    }

    async fn reclaim_small_to_target(
        &self,
        target: u64,
        budget: Option<Arc<crate::background::BackgroundBudget>>,
    ) -> std::io::Result<bool> {
        let excess = self.resident_bytes().saturating_sub(target);
        if excess == 0 {
            return Ok(false);
        }
        match self.small.as_ref() {
            Some(small) => small.reclaim_with_budget(excess, budget).await,
            None => Ok(false),
        }
    }

    // Already unlinked inodes cannot be freed by evicting more objects. Wait for
    // their readers when they cover the remaining excess over the target.
    fn small_readers_cover_excess(&self, target: u64) -> bool {
        self.small
            .as_ref()
            .and_then(|s| s.stats().ok())
            .is_some_and(|s| {
                let excess = self
                    .index
                    .resident_bytes()
                    .saturating_add(s.allocated_bytes)
                    .saturating_sub(target);
                excess > 0 && s.retired_bytes >= excess
            })
    }

    async fn gc_small_idle_at(&self, now: u64) {
        let Some(small) = self.small.as_ref().cloned() else {
            return;
        };
        let age = self.current_tti_ms();
        if age == 0 {
            return;
        }
        let mut cursor = self.small_idle_cursor.lock().await;
        let (scan, deletes) = self.maintenance_batch_limits();
        let scan = scan.min(4096);
        let deletes = deletes.min(256);
        if small.has_recency() {
            let mut position = cursor.recency;
            let store = small.clone();
            let (next, candidates) = tokio::task::spawn_blocking(move || {
                let candidates =
                    store.idle_recency_candidates(&mut position, now, age, scan, deletes);
                (position, candidates)
            })
            .await
            .expect("small object idle scan panicked");
            cursor.recency = next;
            for (unit, ticket) in candidates {
                self.unlink_idle_small(small.clone(), unit, ticket, now)
                    .await;
            }
            return;
        }
        let mut position = cursor.block;
        let lru = self.lru.clone();
        let (next, candidates) = tokio::task::spawn_blocking(move || {
            let candidates = lru.idle_candidates(&mut position, now, age, scan, deletes);
            (
                position,
                candidates
                    .into_iter()
                    .filter(|c| {
                        small.contains(&c.block)
                            || small.contains(&CacheUnit::ExactRange(c.block.clone()))
                    })
                    .collect::<Vec<_>>(),
            )
        })
        .await
        .expect("small object idle scan panicked");
        cursor.block = next;
        for candidate in candidates {
            self.unlink_idle_block(candidate, now).await;
        }
    }

    /// Number of blocks across the ordinary and packed residency directories.
    pub fn block_count(&self) -> u64 {
        self.index.len() as u64 + self.small.as_ref().map_or(0, |s| s.len() as u64)
    }

    /// Allocated disk bytes of indexed cache data files, excluding sidecars.
    pub fn resident_bytes(&self) -> u64 {
        let indexed = self.index.resident_bytes();
        match self.small.as_ref().and_then(|s| s.stats().ok()) {
            Some(stats) => indexed.saturating_add(stats.allocated_bytes),
            None => indexed,
        }
    }

    #[cfg(test)]
    pub(crate) fn logical_resident_bytes(&self) -> u64 {
        self.index.logical_resident_bytes() + self.small.as_ref().map_or(0, |s| s.logical_bytes())
    }

    /// Number of pages resident in L1.
    pub fn l1_page_count(&self) -> u64 {
        self.l1.len() as u64
    }

    /// Bytes resident in L1.
    pub fn l1_resident_bytes(&self) -> u64 {
        self.l1.resident_bytes()
    }

    /// The block covering `offset` of `object`, at the currently cached
    /// version.
    ///
    /// Exposed for benchmarks that need to name a specific page of a warmed
    /// span. Returns `None` if the object's version has not been resolved yet.
    #[doc(hidden)]
    pub fn block_for_bench(&self, object: &ObjectId, offset: u64) -> Option<BlockId> {
        let version = self.cached_version(object)?;
        Some(self.block_for(object, offset, &version))
    }

    /// Drop one page from L1, leaving L2 untouched. Returns whether it was
    /// resident.
    ///
    /// Exposed for tests that need to construct a *partially* L1-resident span
    /// — the state a real worker reaches whenever L1 evicts under pressure
    /// while L2 still holds every page.
    #[doc(hidden)]
    pub fn l1_drop_page_for_test(&self, block: &BlockId, page: PageIndex) -> bool {
        self.l1.remove_page(block, page)
    }

    /// Number of backend loads currently in flight.
    pub fn inflight_loads(&self) -> u64 {
        self.inflight.len() as u64
    }
}

/// Ensure a successful listing reply can cross the control-plane transport.
///
/// The transport reader rejects control payloads above 1 MiB. Check the exact
/// codec output here so the worker can return a small, actionable `Ack(false)`
/// instead of writing a frame that every conforming client must reject.
fn ensure_listing_fits_control_frame(
    prefix: &str,
    entries: &[(String, u64)],
) -> anyhow::Result<()> {
    let message = ControlMessage::ObjectList {
        entries: entries
            .iter()
            .map(|(path, size)| ObjectEntry {
                path: path.clone(),
                size: *size,
            })
            .collect(),
    };
    let encoded = codec::encode(0, &message)
        .map_err(|error| anyhow::anyhow!("encode listing response for {prefix:?}: {error}"))?;
    let payload_len = encoded.len().saturating_sub(HEADER_LEN);
    if payload_len > MAX_CONTROL_PAYLOAD_LEN as usize {
        anyhow::bail!(
            "listing {prefix:?} requires a {payload_len}-byte control response, exceeding the \
             {MAX_CONTROL_PAYLOAD_LEN}-byte transport limit; narrow the namespace prefix"
        );
    }
    Ok(())
}

fn slice(buffer: &bytes::Bytes, offset: u64, len: u64) -> anyhow::Result<bytes::Bytes> {
    let start = usize::try_from(offset).map_err(|_| anyhow::anyhow!("offset is too large"))?;
    if start > buffer.len() {
        anyhow::bail!("offset {offset} beyond block length {} bytes", buffer.len());
    }
    let requested = usize::try_from(len).unwrap_or(usize::MAX);
    let end = start.saturating_add(requested).min(buffer.len());
    Ok(buffer.slice(start..end))
}

fn available_range_len(block_len: u64, offset: u64, requested: u64) -> anyhow::Result<u64> {
    if offset > block_len {
        anyhow::bail!("offset {offset} beyond block length {block_len} bytes");
    }
    Ok(requested.min(block_len - offset))
}

/// Whether an error chain carries a backend [`Error::VersionMismatch`], i.e. an
/// `If-Match` precondition failed because the object was overwritten (issue
/// #163). Used to trigger a single re-resolve-and-retry.
fn is_version_mismatch(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<Error>(),
            Some(Error::VersionMismatch { .. })
        )
    })
}

#[cfg(test)]
fn disk_unit() -> u64 {
    use std::{io::Write, os::unix::fs::MetadataExt, sync::OnceLock};
    static UNIT: OnceLock<u64> = OnceLock::new();
    *UNIT.get_or_init(|| {
        // Keep the file linked until the allocation is measured. Shared
        // filesystems may reject metadata lookups on unlinked open files.
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(&[0; 16]).unwrap();
        file.as_file().sync_all().unwrap();
        file.as_file().metadata().unwrap().blocks() * 512
    })
}

#[cfg(test)]
mod tests {
    use std::collections::hash_map::DefaultHasher;
    use std::collections::VecDeque;
    use std::hash::{Hash, Hasher};
    use std::os::unix::fs::FileExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::SystemTime;

    use async_trait::async_trait;
    use bytes::Bytes;
    use talon_core::{Backend, Error, ListPage, ListedObject, ObjectStat, Result};

    use super::*;

    fn expect_test_version(if_match: Option<&Version>, current: &str) -> Result<()> {
        if let Some(expected) = if_match {
            if expected.as_str() != current {
                return Err(Error::VersionMismatch {
                    expected: expected.0.clone(),
                    found: current.to_owned(),
                });
            }
        }
        Ok(())
    }

    struct MockBackend {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl BackendStore for MockBackend {
        async fn fetch_range(&self, object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if object.object_path == "failure" {
                Err(Error::Backend("simulated failure".into()))
            } else {
                Ok(Bytes::from_static(b"abcdefgh"))
            }
        }

        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            expect_test_version(if_match, "v1")?;
            self.fetch_range(object, offset, len).await
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            Ok(ObjectStat {
                len: 8,
                version: Version::new("v1"),
            })
        }

        async fn delete(&self, _object: &ObjectId) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct BucketBackend {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl BackendStore for BucketBackend {
        fn validate_bucket(&self, backend: Backend, bucket: &str) -> Result<()> {
            if backend == Backend::S3 && matches!(bucket, "bucket-a" | "bucket-b") {
                Ok(())
            } else {
                Err(Error::Backend("unconfigured bucket".into()))
            }
        }

        fn validate_object(&self, object: &ObjectId) -> Result<()> {
            self.validate_bucket(object.backend, &object.bucket)?;
            if object.object_path == "disallowed-key" {
                return Err(Error::Backend("disallowed object key".into()));
            }
            Ok(())
        }

        async fn fetch_range(&self, object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let body = if object.bucket == "bucket-a" {
                b"aaaaaaaa"
            } else {
                b"bbbbbbbb"
            };
            Ok(Bytes::copy_from_slice(
                &body[offset as usize..(offset + len).min(8) as usize],
            ))
        }

        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            expect_test_version(if_match, "v1")?;
            self.fetch_range(object, offset, len).await
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(ObjectStat {
                len: 8,
                version: Version::new("v1"),
            })
        }

        async fn list_objects(
            &self,
            _bucket: &str,
            _prefix: &str,
            _cursor: Option<&str>,
            _max_keys: u32,
        ) -> Result<ListPage> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(ListPage::default())
        }

        async fn put(&self, _object: &ObjectId, _body: Bytes) -> Result<Version> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(Version::new("v2"))
        }

        async fn put_file(&self, _object: &ObjectId, _path: &Path, _len: u64) -> Result<Version> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(Version::new("v2"))
        }

        async fn delete(&self, _object: &ObjectId) -> Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn bucket_runtime(paged: bool) -> (tempfile::TempDir, Arc<BucketBackend>, WorkerRuntime) {
        let root = tempfile::tempdir().unwrap();
        let backend = Arc::new(BucketBackend::default());
        // No configured_backend: bucket validation must also protect this runtime.
        let runtime = WorkerRuntime::new_with_l1(
            WholeBlockStore::open(root.path()).unwrap(),
            paged.then(|| PagedBlockStore::open(root.path().join("paged"), 4).unwrap()),
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend.clone(),
            8,
            0,
            64,
            4,
            WorkerMetrics::new(1024),
        );
        (root, backend, runtime)
    }

    fn assert_bucket_rejected<T>(result: anyhow::Result<T>) {
        let error = match result {
            Ok(_) => panic!("runtime accepted an unconfigured bucket"),
            Err(error) => error,
        };
        assert!(
            matches!(error.downcast_ref::<Error>(), Some(Error::Backend(message))
                if message == "unconfigured bucket"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn bucket_validation_precedes_resident_and_zero_length_reads() {
        for paged in [false, true] {
            let (_root, backend, runtime) = bucket_runtime(paged);
            // Simulate resident state left by an earlier worker configuration.
            for version in [Version::new("v1"), Version::new(UNCHECKED_VERSION)] {
                let object = ObjectId::new(Backend::S3, "unconfigured", version.as_str());
                let block = BlockId::new(object.clone(), 0, 8, version.clone());
                runtime
                    .commit_cached_block(&block, Bytes::from_static(b"resident"))
                    .await
                    .unwrap();
                runtime.admit_l1_pages(&block, 0, Bytes::from_static(b"resident"));
                runtime.store_version(&object, &version, 8);
                assert!(runtime.l1_page_count() > 0);

                for len in [0, 4] {
                    let request = RangeRequest {
                        object: object.clone(),
                        offset: 0,
                        len,
                    };
                    assert_bucket_rejected(runtime.serve_range(&request).await);
                    assert_bucket_rejected(runtime.serve(&request).await);
                    assert_bucket_rejected(runtime.serve_versioned(&request, &version, 8).await);
                    assert_bucket_rejected(
                        runtime
                            .serve_cached(&CachedRangeRequest {
                                object: object.clone(),
                                offset: 0,
                                len,
                                version: version.clone(),
                            })
                            .await,
                    );
                }
                assert_bucket_rejected(runtime.stat_object(&object).await);
            }
            assert_bucket_rejected(runtime.list_objects("s3/unconfigured").await);
            assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn bucket_validation_precedes_cache_admission_and_origin_mutations() {
        for paged in [false, true] {
            let (root, backend, runtime) = bucket_runtime(paged);
            let object = ObjectId::new(Backend::S3, "unconfigured", "same-key");
            let block = BlockId::new(object.clone(), 0, 8, Version::new("v1"));
            runtime
                .commit_cached_block(&block, Bytes::from_static(b"resident"))
                .await
                .unwrap();
            runtime.store_version(&object, &Version::new("v1"), 8);

            for version in ["v1", "v2"] {
                let admission = CachedBlockPutRequest {
                    block: BlockId::new(object.clone(), 0, 8, Version::new(version)),
                    object_len: 8,
                    body_len: 8,
                };
                assert_bucket_rejected(runtime.validate_cached_block_admission(&admission));
                assert_bucket_rejected(
                    runtime
                        .admit_cached_block(&admission, Bytes::from_static(b"replaced"))
                        .await,
                );
            }
            for body in [Bytes::new(), Bytes::from_static(b"replaced")] {
                assert_bucket_rejected(runtime.write_object(&object, body).await);
            }
            for len in [0, 8, 16] {
                assert_bucket_rejected(
                    runtime
                        .write_object_file(&object, &root.path().join("missing"), len)
                        .await,
                );
            }
            assert_bucket_rejected(runtime.delete_object(&object).await);
            assert_eq!(runtime.block_count(), 1);
            assert_eq!(runtime.cached_version(&object), Some(Version::new("v1")));
            assert_eq!(
                runtime
                    .serve_range_at(
                        &RangeRequest {
                            object,
                            offset: 0,
                            len: 8,
                        },
                        &block.version,
                        Some(8),
                    )
                    .await
                    .unwrap(),
                "resident"
            );
            assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn bucket_validation_precedes_load_hits_and_keeps_valid_batch_assignments() {
        for paged in [false, true] {
            let (_root, backend, runtime) = bucket_runtime(paged);
            let object = ObjectId::new(Backend::S3, "unconfigured", "same-key");
            let mut assignments = Vec::new();
            for version in [Version::new("v1"), Version::new(UNCHECKED_VERSION)] {
                let block = BlockId::new(object.clone(), 0, 8, version);
                runtime
                    .commit_cached_block(&block, Bytes::from_static(b"resident"))
                    .await
                    .unwrap();
                assert_bucket_rejected(runtime.load_block(&block, 8).await);
                assignments.push(talon_transport::LoadBlockRequest { block, len: 8 });
            }
            assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
            let allowed = ObjectId::new(Backend::S3, "bucket-a", "same-key");
            assignments.push(talon_transport::LoadBlockRequest {
                block: BlockId::new(allowed.clone(), 0, 8, Version::new("v1")),
                len: 8,
            });
            let failures = runtime.batch_load(&assignments).await.unwrap();
            assert_eq!(
                failures
                    .iter()
                    .map(|failure| failure.index)
                    .collect::<Vec<_>>(),
                [0, 1]
            );
            assert!(failures
                .iter()
                .all(|failure| failure.error.contains("unconfigured bucket")));
            let calls = backend.calls.load(Ordering::SeqCst);
            assert!(
                calls > 0,
                "the allowed batch assignment must fetch its data"
            );
            assert_eq!(
                runtime
                    .serve_cached(&CachedRangeRequest {
                        object: allowed,
                        offset: 0,
                        len: 8,
                        version: Version::new("v1"),
                    })
                    .await
                    .unwrap(),
                "aaaaaaaa"
            );
            assert_eq!(backend.calls.load(Ordering::SeqCst), calls);
        }
    }

    #[tokio::test]
    async fn object_validation_precedes_cache_access_and_mutation() {
        for paged in [false, true] {
            for version in [Version::new("v1"), Version::new(UNCHECKED_VERSION)] {
                let (root, backend, runtime) = bucket_runtime(paged);
                let object = ObjectId::new(Backend::S3, "bucket-a", "disallowed-key");
                let block = BlockId::new(object.clone(), 0, 8, version.clone());
                // A valid bucket alone must not authorize a cached invalid object target.
                runtime
                    .commit_cached_block(&block, Bytes::from_static(b"resident"))
                    .await
                    .unwrap();
                runtime.admit_l1_pages(&block, 0, Bytes::from_static(b"resident"));
                runtime.store_version(&object, &version, 8);

                for len in [0, 4] {
                    let request = RangeRequest {
                        object: object.clone(),
                        offset: 0,
                        len,
                    };
                    let cached = CachedRangeRequest {
                        object: object.clone(),
                        offset: 0,
                        len,
                        version: version.clone(),
                    };
                    for (operation, result) in [
                        ("range", runtime.serve_range(&request).await.map(drop)),
                        ("serve", runtime.serve(&request).await.map(drop)),
                        (
                            "versioned",
                            runtime
                                .serve_versioned(&request, &version, 8)
                                .await
                                .map(drop),
                        ),
                        ("cached", runtime.serve_cached(&cached).await.map(drop)),
                    ] {
                        let error = result.expect_err(operation);
                        assert!(
                            error.to_string().contains("disallowed object key"),
                            "{operation}: {error:#}"
                        );
                    }
                }
                let admission = CachedBlockPutRequest {
                    block: block.clone(),
                    object_len: 8,
                    body_len: 8,
                };
                let missing = root.path().join("missing");
                for (operation, result) in [
                    ("stat", runtime.stat_object(&object).await.map(drop)),
                    (
                        "validate admission",
                        runtime.validate_cached_block_admission(&admission),
                    ),
                    (
                        "admit",
                        runtime
                            .admit_cached_block(&admission, Bytes::from_static(b"replaced"))
                            .await,
                    ),
                    (
                        "write",
                        runtime.write_object(&object, Bytes::new()).await.map(drop),
                    ),
                    (
                        "write file",
                        runtime
                            .write_object_file(&object, &missing, 8)
                            .await
                            .map(drop),
                    ),
                    (
                        "stream file",
                        runtime
                            .write_object_file(&object, &missing, 16)
                            .await
                            .map(drop),
                    ),
                    ("delete", runtime.delete_object(&object).await),
                    ("load", runtime.load_block(&block, 8).await),
                ] {
                    let error = result.expect_err(operation);
                    assert!(
                        error.to_string().contains("disallowed object key"),
                        "{operation}: {error:#}"
                    );
                }
                let failures = runtime
                    .batch_load(&[talon_transport::LoadBlockRequest {
                        block: block.clone(),
                        len: 8,
                    }])
                    .await
                    .unwrap();
                assert_eq!(failures.len(), 1);
                assert_eq!(failures[0].index, 0);
                assert!(failures[0].error.contains("disallowed object key"));
                assert_eq!(runtime.block_count(), 1);
                assert_eq!(runtime.cached_version(&object), Some(version.clone()));
                assert_eq!(
                    runtime
                        .serve_range_at(
                            &RangeRequest {
                                object,
                                offset: 0,
                                len: 8
                            },
                            &version,
                            Some(8),
                        )
                        .await
                        .unwrap(),
                    "resident"
                );
                assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
            }
        }
    }

    #[tokio::test]
    async fn configured_buckets_keep_same_key_and_version_cache_entries_isolated() {
        for paged in [false, true] {
            let (_root, backend, runtime) = bucket_runtime(paged);
            let runtime = runtime.with_backend_kind(Backend::S3);
            for (bucket, expected) in [("bucket-a", "aaaa"), ("bucket-b", "bbbb")] {
                assert_eq!(
                    runtime
                        .serve_range(&RangeRequest {
                            object: ObjectId::new(Backend::S3, bucket, "same-key"),
                            offset: 0,
                            len: 4,
                        })
                        .await
                        .unwrap(),
                    expected
                );
            }
            let calls = backend.calls.load(Ordering::SeqCst);
            assert_eq!(calls, 4, "one HEAD and one fetch per bucket");
            for (bucket, expected) in [("bucket-a", "aaaa"), ("bucket-b", "bbbb")] {
                assert_eq!(
                    runtime
                        .serve_cached(&CachedRangeRequest {
                            object: ObjectId::new(Backend::S3, bucket, "same-key"),
                            offset: 0,
                            len: 4,
                            version: Version::new("v1"),
                        })
                        .await
                        .unwrap(),
                    expected
                );
            }
            assert_eq!(backend.calls.load(Ordering::SeqCst), calls);
        }
    }

    struct ListingBackend {
        pages: Mutex<VecDeque<ListPage>>,
        calls: AtomicUsize,
    }

    impl ListingBackend {
        fn new(pages: impl IntoIterator<Item = ListPage>) -> Self {
            Self {
                pages: Mutex::new(pages.into_iter().collect()),
                calls: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl BackendStore for ListingBackend {
        async fn list_objects(
            &self,
            _bucket: &str,
            _prefix: &str,
            _cursor: Option<&str>,
            _max_keys: u32,
        ) -> Result<ListPage> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.pages
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| Error::Backend("unexpected extra listing page".into()))
        }

        async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
            Err(Error::Backend("not used by listing tests".into()))
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            Err(Error::Backend("not used by listing tests".into()))
        }
    }

    fn request(path: &str) -> RangeRequest {
        RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", path),
            offset: 0,
            len: 4,
        }
    }

    fn runtime(backend: Arc<MockBackend>, metrics: WorkerMetrics, root: &PathBuf) -> WorkerRuntime {
        WorkerRuntime::new(
            WholeBlockStore::open(root).unwrap(),
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend,
            8,
            0,
            metrics,
        )
        .with_test_maintenance()
        // Most tests assert version-sensitivity per read; a zero TTL keeps the
        // resolved-version cache from masking a source overwrite between reads.
        .with_version_ttl(Duration::ZERO)
    }

    fn listing_runtime(backend: Arc<ListingBackend>, root: &Path) -> WorkerRuntime {
        WorkerRuntime::new(
            WholeBlockStore::open(root).unwrap(),
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend,
            8,
            0,
            WorkerMetrics::new(1024),
        )
        .with_test_maintenance()
        .with_backend_kind(Backend::Azure)
    }

    fn listing_page(page: usize, count: usize, has_next: bool) -> ListPage {
        ListPage {
            objects: (0..count)
                .map(|index| ListedObject {
                    key: format!("dir/object-{page}-{index}"),
                    size: index as u64,
                })
                .collect(),
            next: has_next.then(|| format!("cursor-{page}")),
        }
    }

    #[tokio::test]
    async fn listing_rejects_a_backend_prefix_for_another_worker() {
        let root = tmp_root();
        let backend = Arc::new(ListingBackend::new([listing_page(0, 1, false)]));
        let runtime = listing_runtime(Arc::clone(&backend), &root);

        let error = runtime.list_objects("s3/bucket/dir").await.unwrap_err();

        assert!(error.to_string().contains("configured for az"));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        std::fs::remove_dir_all(root).ok();
    }

    fn assert_backend_mismatch(error: anyhow::Error) {
        let detail = error.to_string();
        assert!(detail.contains("selects backend s3"), "{detail}");
        assert!(detail.contains("configured for az"), "{detail}");
    }

    #[tokio::test]
    async fn object_operations_reject_a_backend_for_another_worker() {
        let root = tmp_root();
        let backend = Arc::new(ListingBackend::new([]));
        let runtime = listing_runtime(Arc::clone(&backend), &root);
        let object = ObjectId::new(Backend::S3, "bucket", "object");
        let request = RangeRequest {
            object: object.clone(),
            offset: 0,
            len: 0,
        };

        assert_backend_mismatch(runtime.serve_range(&request).await.unwrap_err());
        let serve_error = match runtime.serve(&request).await {
            Ok(_) => panic!("serve accepted an object for another backend"),
            Err(error) => error,
        };
        assert_backend_mismatch(serve_error);
        assert_backend_mismatch(runtime.stat_object(&object).await.unwrap_err());
        assert_backend_mismatch(
            runtime
                .write_object(&object, Bytes::from_static(b"x"))
                .await
                .unwrap_err(),
        );
        assert_backend_mismatch(
            runtime
                .write_object_file(&object, Path::new("unused-mismatched-backend-file"), 9)
                .await
                .unwrap_err(),
        );
        assert_backend_mismatch(runtime.delete_object(&object).await.unwrap_err());

        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn listing_reports_object_limit_instead_of_returning_a_partial_success() {
        let root = tmp_root();
        let pages = (0..10).map(|page| listing_page(page, 1000, true));
        let backend = Arc::new(ListingBackend::new(pages));
        let runtime = listing_runtime(Arc::clone(&backend), &root);

        let error = runtime.list_objects("az/bucket/dir").await.unwrap_err();

        assert!(error.to_string().contains("10,000-object"));
        assert!(error.to_string().contains("narrow the namespace prefix"));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 10);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn listing_reports_page_limit_instead_of_returning_a_partial_success() {
        let root = tmp_root();
        let pages = (0..MAX_LIST_PAGES).map(|page| listing_page(page, 1, true));
        let backend = Arc::new(ListingBackend::new(pages));
        let runtime = listing_runtime(Arc::clone(&backend), &root);

        let error = runtime.list_objects("az/bucket/dir").await.unwrap_err();

        assert!(error.to_string().contains("20 backend pages"));
        assert!(error.to_string().contains("narrow the namespace prefix"));
        assert_eq!(backend.calls.load(Ordering::SeqCst), MAX_LIST_PAGES);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn listing_accepts_exact_object_and_page_boundaries_when_complete() {
        let root = tmp_root();
        let pages = (0..MAX_LIST_PAGES).map(|page| {
            listing_page(
                page,
                MAX_LIST_OBJECTS / MAX_LIST_PAGES,
                page + 1 < MAX_LIST_PAGES,
            )
        });
        let backend = Arc::new(ListingBackend::new(pages));
        let runtime = listing_runtime(Arc::clone(&backend), &root);

        let entries = runtime.list_objects("az/bucket/dir").await.unwrap();

        assert_eq!(entries.len(), MAX_LIST_OBJECTS);
        assert_eq!(backend.calls.load(Ordering::SeqCst), MAX_LIST_PAGES);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn listing_reports_transport_limit_before_writing_an_oversized_frame() {
        let root = tmp_root();
        let page = ListPage {
            objects: vec![ListedObject {
                key: "x".repeat(MAX_CONTROL_PAYLOAD_LEN as usize),
                size: 1,
            }],
            next: None,
        };
        let backend = Arc::new(ListingBackend::new([page]));
        let runtime = listing_runtime(Arc::clone(&backend), &root);

        let error = runtime.list_objects("az/bucket").await.unwrap_err();

        assert!(error.to_string().contains("transport limit"));
        assert!(error.to_string().contains("narrow the namespace prefix"));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        std::fs::remove_dir_all(root).ok();
    }

    fn runtime_l1(
        backend: Arc<MockBackend>,
        metrics: WorkerMetrics,
        root: &PathBuf,
        l2_capacity: u64,
        l1_capacity: u64,
        l1_page_size: u64,
    ) -> WorkerRuntime {
        WorkerRuntime::new_with_l1(
            WholeBlockStore::open(root).unwrap(),
            None,
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend,
            8,
            l2_capacity.div_ceil(8) * disk_unit(),
            l1_capacity,
            l1_page_size,
            metrics,
        )
        .with_version_ttl(Duration::ZERO)
    }

    #[tokio::test]
    async fn miss_then_hit_records_cache_and_backend_metrics() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = runtime(Arc::clone(&backend), metrics.clone(), &root);

        assert_eq!(
            runtime.serve_range(&request("ok")).await.unwrap(),
            Bytes::from_static(b"abcd")
        );
        assert_eq!(
            runtime.serve_range(&request("ok")).await.unwrap(),
            Bytes::from_static(b"abcd")
        );
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.block_count(), 1);

        let rendered = metrics.render();
        assert!(rendered.contains("talon_worker_cache_misses_total{form=\"whole\"} 1"));
        assert!(rendered.contains("talon_worker_cache_hits_total{form=\"whole\"} 1"));
        assert!(rendered.contains("talon_worker_backend_fetch_bytes_total{backend=\"azure\"} 8"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn l1_origin_fill_then_hit_uses_memory_bytes() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = runtime_l1(Arc::clone(&backend), metrics.clone(), &root, 1024, 16, 8);

        match runtime.serve(&request("l1")).await.unwrap() {
            ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
            ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
                panic!("origin miss must return fetched bytes")
            }
        }
        assert_eq!(runtime.l1_page_count(), 1);
        assert_eq!(runtime.l1_resident_bytes(), 8);

        match runtime.serve(&request("l1")).await.unwrap() {
            ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
            ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
                panic!("eligible warm block must hit L1")
            }
        }
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        let rendered = metrics.render();
        assert!(rendered.contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 1"));
        assert!(rendered.contains("talon_worker_cache_tier_misses_total{tier=\"l1\"} 1"));
        assert!(rendered.contains("talon_worker_cache_tier_misses_total{tier=\"l2\"} 1"));
        assert!(rendered.contains("talon_worker_l1_admissions_total 1"));
        assert!(rendered.contains("talon_worker_l1_pages 1"));
        assert!(rendered.contains("talon_worker_l1_resident_bytes 8"));
        assert!(rendered.contains("talon_worker_l1_capacity_bytes 16"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn disabled_l1_preserves_l2_sendfile_behavior() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = runtime_l1(Arc::clone(&backend), metrics.clone(), &root, 1024, 0, 0);

        let _ = runtime.serve(&request("disabled")).await.unwrap();
        assert_eq!(
            read_handle(runtime.serve(&request("disabled")).await.unwrap()),
            b"abcd"
        );
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.l1_page_count(), 0);
        assert_eq!(runtime.l1_resident_bytes(), 0);
        let rendered = metrics.render();
        assert!(rendered.contains("talon_worker_cache_tier_hits_total{tier=\"l2\"} 1"));
        assert!(rendered.contains("talon_worker_l1_admissions_total 0"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn entry_at_l1_size_limit_is_admitted() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let runtime = runtime_l1(
            Arc::clone(&backend),
            WorkerMetrics::new(1024),
            &root,
            1024,
            8,
            8,
        );

        let _ = runtime.serve(&request("boundary")).await.unwrap();
        assert_eq!(runtime.l1_page_count(), 1);
        assert_eq!(runtime.l1_resident_bytes(), 8);
        match runtime.serve(&request("boundary")).await.unwrap() {
            ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
            ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
                panic!("entry at the limit must be admitted to L1")
            }
        }
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn block_larger_than_l1_still_caches_its_hot_page() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = runtime_l1(Arc::clone(&backend), metrics.clone(), &root, 1024, 16, 4);

        let _ = runtime.serve(&request("large")).await.unwrap();
        assert_eq!(runtime.l1_page_count(), 1);
        match runtime.serve(&request("large")).await.unwrap() {
            ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
            ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
                panic!("hot page must be served from L1")
            }
        }
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        assert!(metrics
            .render()
            .contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 1"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn different_ranges_of_one_block_admit_only_their_touched_pages() {
        let root = tmp_root();
        let calls = Arc::new(AtomicUsize::new(0));
        let backend = Arc::new(CountingRampBackend {
            block_size: 16,
            calls: Arc::clone(&calls),
        });
        let runtime = WorkerRuntime::new_with_l1(
            WholeBlockStore::open(&root).unwrap(),
            None,
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend,
            16,
            1024,
            8,
            4,
            WorkerMetrics::new(1024),
        )
        .with_version_ttl(Duration::ZERO);
        let object = ObjectId::new(Backend::Azure, "container", "page-hotness");

        let first = RangeRequest {
            object: object.clone(),
            offset: 1,
            len: 2,
        };
        assert_eq!(runtime.serve_range(&first).await.unwrap(), expected(1, 2));
        let block = BlockId::new(object.clone(), 0, 16, Version::new("v1"));
        assert!(runtime.l1.get_page(&block, PageIndex(0)).is_some());
        assert!(runtime.l1.get_page(&block, PageIndex(1)).is_none());
        assert!(runtime.l1.get_page(&block, PageIndex(2)).is_none());
        assert_eq!(runtime.l1_page_count(), 1);

        let second = RangeRequest {
            object,
            offset: 9,
            len: 2,
        };
        assert_eq!(runtime.serve_range(&second).await.unwrap(), expected(9, 2));
        assert!(runtime.l1.get_page(&block, PageIndex(0)).is_some());
        assert!(runtime.l1.get_page(&block, PageIndex(1)).is_none());
        assert!(runtime.l1.get_page(&block, PageIndex(2)).is_some());
        assert!(runtime.l1.get_page(&block, PageIndex(3)).is_none());
        assert_eq!(runtime.l1_page_count(), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn range_crossing_page_boundaries_admits_and_hits_all_touched_pages() {
        let root = tmp_root();
        let calls = Arc::new(AtomicUsize::new(0));
        let backend = Arc::new(CountingRampBackend {
            block_size: 16,
            calls: Arc::clone(&calls),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = WorkerRuntime::new_with_l1(
            WholeBlockStore::open(&root).unwrap(),
            None,
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend,
            16,
            1024,
            16,
            4,
            metrics.clone(),
        )
        .with_version_ttl(Duration::ZERO);
        let request = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "cross-pages"),
            offset: 3,
            len: 10,
        };

        assert_eq!(
            runtime.serve_range(&request).await.unwrap(),
            expected(3, 10)
        );
        assert_eq!(runtime.l1_page_count(), 4);
        assert_eq!(
            runtime.serve_range(&request).await.unwrap(),
            expected(3, 10)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(metrics
            .render()
            .contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 1"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn default_large_block_can_cache_one_small_hot_page() {
        const BLOCK_SIZE: u32 = 256 << 20;
        const PAGE_SIZE: u64 = 256 << 10;

        let root = tmp_root();
        let store = WholeBlockStore::open(&root).unwrap();
        let object = ObjectId::new(Backend::Azure, "container", "large-block");
        let block = BlockId::new(object.clone(), 0, BLOCK_SIZE, Version::new("v1"));
        let bytes = Bytes::from(vec![7_u8; (PAGE_SIZE * 2) as usize]);
        store.put(&block, bytes.clone()).await.unwrap();
        let index = Arc::new(BlockIndex::new());
        index.commit(BlockMeta {
            id: block.clone(),
            form: BlockForm::Whole,
            len: bytes.len() as u64,
        });
        let runtime = WorkerRuntime::new_with_l1(
            store,
            None,
            index,
            Arc::new(InFlightLoads::new()),
            Arc::new(RampBackend {
                block_size: BLOCK_SIZE as u64,
            }),
            BLOCK_SIZE,
            BLOCK_SIZE as u64,
            PAGE_SIZE * 2,
            PAGE_SIZE,
            WorkerMetrics::new(BLOCK_SIZE as u64),
        );
        runtime.store_version(&object, &Version::new("v1"), 0);
        let request = RangeRequest {
            object,
            offset: PAGE_SIZE + 17,
            len: 64,
        };

        assert_eq!(
            runtime.serve_range(&request).await.unwrap(),
            Bytes::from(vec![7_u8; 64])
        );
        assert_eq!(runtime.l1_page_count(), 1);
        assert!(runtime.l1.get_page(&block, PageIndex(0)).is_none());
        assert!(runtime.l1.get_page(&block, PageIndex(1)).is_some());
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn l1_eviction_falls_back_to_l2_without_origin_fetch() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = runtime_l1(Arc::clone(&backend), metrics.clone(), &root, 1024, 8, 8);

        let _ = runtime.serve(&request("a")).await.unwrap();
        let _ = runtime.serve(&request("b")).await.unwrap();
        assert_eq!(runtime.block_count(), 2, "both parents remain in L2");
        assert_eq!(runtime.l1_page_count(), 1, "L1 holds only the MRU block");
        assert_eq!(backend.calls.load(Ordering::SeqCst), 2);

        match runtime.serve(&request("a")).await.unwrap() {
            ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
            ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
                panic!("eligible L2 hit should promote to L1")
            }
        }
        assert_eq!(
            backend.calls.load(Ordering::SeqCst),
            2,
            "L1 eviction must degrade to L2, not origin"
        );
        assert_eq!(runtime.block_count(), 2);
        assert_eq!(runtime.l1_page_count(), 1);
        assert!(metrics
            .render()
            .contains("talon_worker_l1_evictions_total 2"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn l2_eviction_invalidates_inclusive_l1_copy() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let runtime = runtime_l1(Arc::clone(&backend), WorkerMetrics::new(8), &root, 8, 16, 4);
        let full = |name| RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", name),
            offset: 0,
            len: 8,
        };

        let _ = runtime.serve(&full("a")).await.unwrap();
        assert_eq!(runtime.l1_page_count(), 2);
        let _ = runtime.serve(&full("b")).await.unwrap();
        assert_eq!(runtime.block_count(), 1, "L2 capacity keeps one block");
        assert_eq!(
            runtime.l1_page_count(),
            2,
            "evicted L2 parent must remove all of its child pages"
        );

        let _ = runtime.serve(&full("a")).await.unwrap();
        assert_eq!(
            backend.calls.load(Ordering::SeqCst),
            3,
            "reading the L2-evicted block must fetch origin again"
        );
        assert_eq!(runtime.block_count(), 1);
        assert_eq!(runtime.l1_page_count(), 2);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn restart_rebuilds_l2_then_promotes_without_refetching_body() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let first = runtime_l1(
            Arc::clone(&backend),
            WorkerMetrics::new(1024),
            &root,
            1024,
            16,
            4,
        );
        let _ = first.serve(&request("restart")).await.unwrap();
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        drop(first);

        let store = WholeBlockStore::open(&root).unwrap();
        let index = Arc::new(BlockIndex::new());
        for entry in store.scan_allocated().unwrap() {
            index.commit_stored(entry);
        }
        let restarted = WorkerRuntime::new_with_l1(
            store,
            None,
            index,
            Arc::new(InFlightLoads::new()),
            Arc::clone(&backend) as Arc<dyn BackendStore>,
            8,
            1024,
            16,
            4,
            WorkerMetrics::new(1024),
        )
        .with_version_ttl(Duration::ZERO);
        assert_eq!(restarted.l1_page_count(), 0);
        assert_eq!(restarted.block_count(), 1);

        match restarted.serve(&request("restart")).await.unwrap() {
            ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
            ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
                panic!("eligible L2 block should promote after restart")
            }
        }
        assert_eq!(
            backend.calls.load(Ordering::SeqCst),
            1,
            "restart promotion must not refetch object bytes"
        );
        assert_eq!(restarted.l1_page_count(), 1);
        let block = restarted.block_for(
            &ObjectId::new(Backend::Azure, "container", "restart"),
            0,
            &Version::new("v1"),
        );
        assert!(restarted.l1.get_page(&block, PageIndex(0)).is_some());
        assert!(restarted.l1.get_page(&block, PageIndex(1)).is_none());
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn stale_l2_index_entry_refetches_after_file_disappears() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let runtime = runtime_l1(
            Arc::clone(&backend),
            WorkerMetrics::new(1024),
            &root,
            1024,
            16,
            4,
        );
        let req = request("lost-file");
        assert_eq!(
            runtime.serve_range(&req).await.unwrap(),
            Bytes::from_static(b"abcd")
        );

        let block = runtime.block_for(&req.object, req.offset, &Version::new("v1"));
        runtime.l1.remove_block(&block);
        runtime.store.delete(&block).await.unwrap();
        assert!(
            runtime.index.get(&block).is_some(),
            "test must leave stale metadata behind"
        );

        assert_eq!(
            runtime.serve_range(&req).await.unwrap(),
            Bytes::from_static(b"abcd")
        );
        assert_eq!(backend.calls.load(Ordering::SeqCst), 2);
        assert!(runtime.index.get(&block).is_some());
        assert_eq!(runtime.l1_page_count(), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn concurrent_warm_reads_are_all_served_from_l1() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = Arc::new(runtime_l1(
            Arc::clone(&backend),
            metrics.clone(),
            &root,
            1024,
            16,
            4,
        ));
        let _ = runtime.serve(&request("hot")).await.unwrap();

        let mut tasks = Vec::new();
        for _ in 0..64 {
            let runtime = Arc::clone(&runtime);
            tasks.push(tokio::spawn(async move {
                runtime.serve_range(&request("hot")).await.unwrap()
            }));
        }
        for task in tasks {
            assert_eq!(task.await.unwrap(), Bytes::from_static(b"abcd"));
        }
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        assert!(metrics
            .render()
            .contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 64"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn cross_block_read_is_filled_then_served_entirely_from_l1() {
        let root = tmp_root();
        let calls = Arc::new(AtomicUsize::new(0));
        let backend = Arc::new(CountingRampBackend {
            block_size: 8,
            calls: Arc::clone(&calls),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = WorkerRuntime::new_with_l1(
            WholeBlockStore::open(&root).unwrap(),
            None,
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend,
            8,
            2 * disk_unit(),
            16,
            4,
            metrics.clone(),
        )
        .with_version_ttl(Duration::ZERO);
        let req = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "cross-l1"),
            offset: 6,
            len: 8,
        };

        assert_eq!(runtime.serve_range(&req).await.unwrap(), expected(6, 8));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(runtime.l1_page_count(), 3);
        assert_eq!(runtime.l1_resident_bytes(), 12);

        assert_eq!(runtime.serve_range(&req).await.unwrap(), expected(6, 8));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "both blocks must be served from L1 after the first read"
        );
        assert!(metrics
            .render()
            .contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 2"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn backend_failure_does_not_populate_either_cache_tier() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let runtime = runtime_l1(
            Arc::clone(&backend),
            WorkerMetrics::new(1024),
            &root,
            1024,
            16,
            4,
        );

        assert!(runtime.serve(&request("failure")).await.is_err());
        assert_eq!(runtime.inflight_loads(), 0);
        assert_eq!(runtime.block_count(), 0);
        assert_eq!(runtime.logical_resident_bytes(), 0);
        assert_eq!(runtime.l1_page_count(), 0);
        assert_eq!(runtime.l1_resident_bytes(), 0);
        std::fs::remove_dir_all(root).ok();
    }

    /// Read the bytes a `Sendfile` outcome would transmit, straight from its fd.
    pub(super) fn read_handle(outcome: ServeOutcome) -> Vec<u8> {
        use std::io::{Read, Seek, SeekFrom};
        match outcome {
            ServeOutcome::Sendfile(handle) => {
                // Dup: the descriptor is shared, so this reader must not close it.
                let mut f = std::fs::File::from(handle.fd.try_clone().unwrap());
                f.seek(SeekFrom::Start(handle.offset)).unwrap();
                let mut buf = vec![0u8; handle.len as usize];
                f.read_exact(&mut buf).unwrap();
                buf
            }
            ServeOutcome::SendfileMany(handles) => {
                // Concatenate the segments in order: this is what the wire sees
                // after N sendfile calls, so tests can assert on the payload.
                let mut out = Vec::new();
                for handle in handles {
                    let mut f = std::fs::File::from(handle.fd.try_clone().unwrap());
                    f.seek(SeekFrom::Start(handle.offset)).unwrap();
                    let mut buf = vec![0u8; handle.len as usize];
                    f.read_exact(&mut buf).unwrap();
                    out.extend_from_slice(&buf);
                }
                out
            }
            ServeOutcome::Bytes(_) => panic!("expected Sendfile, got Bytes"),
        }
    }

    #[tokio::test]
    async fn serve_uses_sendfile_on_a_resident_hit() {
        // First serve is a miss → in-memory Bytes (block just fetched). The
        // second serve of the same resident block returns a Sendfile handle over
        // exactly the requested sub-range, byte-for-byte (issue #179).
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let runtime = runtime(Arc::clone(&backend), WorkerMetrics::new(1024), &root);

        // Miss: bytes path.
        match runtime.serve(&request("ok")).await.unwrap() {
            ServeOutcome::Bytes(b) => assert_eq!(b, Bytes::from_static(b"abcd")),
            ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
                panic!("first serve (miss) must be Bytes")
            }
        }

        // Hit: sendfile path, exact sub-range.
        let outcome = runtime.serve(&request("ok")).await.unwrap();
        assert_eq!(read_handle(outcome), b"abcd");
        // No second backend fetch.
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn standalone_paged_store_retains_and_reclaims_a_fill() {
        use std::os::unix::fs::MetadataExt;

        let root = tempfile::tempdir().unwrap();
        let block_size = talon_core::WorkerConfig::default().block_size;
        let origin = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let lock = Arc::new(crate::page_access_store::CacheRootLock::acquire(root.path()).unwrap());
        let service = crate::catalog::service(lock).unwrap();
        let catalog = crate::catalog::Catalog::with_service(
            &service,
            root.path(),
            crate::catalog::transaction_budget(),
            None,
        )
        .unwrap();
        let store = WholeBlockStore::open_with_catalog(
            root.path(),
            Arc::new(crate::fd_cache::FdCache::new(8)),
            catalog.clone(),
        )
        .unwrap();
        let runtime = WorkerRuntime::new_with_l1(
            store,
            Some(PagedBlockStore::open(root.path().join("paged"), 4096).unwrap()),
            Arc::new(catalog.index(0)),
            Arc::new(InFlightLoads::new()),
            origin.clone(),
            block_size,
            0,
            0,
            0,
            WorkerMetrics::new(0),
        );
        let request = RangeRequest {
            object: ObjectId::new(Backend::S3, "bucket", "ok"),
            offset: 0,
            len: 8,
        };
        let block = BlockId::new(request.object.clone(), 0, block_size, Version::new("v1"));
        let probe = CachedRangeRequest {
            object: request.object.clone(),
            version: block.version.clone(),
            offset: 0,
            len: 8,
        };
        let dir = runtime.paged.as_ref().unwrap().dir_for(&block);

        assert_eq!(
            runtime.serve_range(&request).await.unwrap(),
            &b"abcdefgh"[..]
        );
        let allocated = std::fs::metadata(dir.join("0.page")).unwrap().blocks() * 512;
        assert!(allocated > 0);
        assert_eq!(
            runtime.serve_cached(&probe).await.unwrap(),
            &b"abcdefgh"[..]
        );
        assert_eq!(
            runtime.serve_range(&request).await.unwrap(),
            &b"abcdefgh"[..]
        );
        assert_eq!(origin.calls.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.resident_bytes(), allocated);
        assert_eq!(runtime.lru.total_bytes(), allocated);
        assert_eq!(runtime.index.page_count(), 1);
        assert_eq!(runtime.lru.len(), 1);

        // A journal checkpoint must continue to contain only journal-owned rows.
        runtime.store.checkpoint_catalog().await.unwrap();
        let candidates = runtime.lru.block_candidates(&block);
        assert_eq!(candidates.len(), 1);
        runtime.delete_object(&request.object).await.unwrap();
        assert!(!dir.exists());
        assert_eq!(runtime.index.page_count(), 0);
        assert_eq!(runtime.resident_bytes(), 0);
        assert_eq!(runtime.lru.total_bytes(), 0);
        assert!(runtime
            .serve_cached(&probe)
            .await
            .unwrap_err()
            .is::<CacheMiss>());
        assert_eq!(origin.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cache_only_probe_never_fetches_the_backend() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let runtime = runtime(Arc::clone(&backend), WorkerMetrics::new(1024), &root);
        let probe = CachedRangeRequest {
            object: request("ok").object,
            version: Version::new("v1"),
            offset: 0,
            len: 4,
        };

        let miss = runtime.serve_cached(&probe).await.unwrap_err();
        assert!(miss.downcast_ref::<CacheMiss>().is_some());
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);

        assert_eq!(
            runtime.serve_range(&request("ok")).await.unwrap(),
            Bytes::from_static(b"abcd")
        );
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            runtime.serve_cached(&probe).await.unwrap(),
            Bytes::from_static(b"abcd")
        );
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);

        let wrong_version = CachedRangeRequest {
            version: Version::new("different"),
            ..probe
        };
        let miss = runtime.serve_cached(&wrong_version).await.unwrap_err();
        assert!(miss.downcast_ref::<CacheMiss>().is_some());
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn cache_admission_is_versioned_local_only_and_rejects_partial_blocks() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let runtime = runtime(Arc::clone(&backend), WorkerMetrics::new(1024), &root);
        let object = request("admitted").object;
        let block = BlockId::new(object.clone(), 0, 8, Version::new("origin-v2"));
        let admission = CachedBlockPutRequest {
            block: block.clone(),
            object_len: 8,
            body_len: 8,
        };

        runtime
            .admit_cached_block(&admission, Bytes::from_static(b"gateway!"))
            .await
            .unwrap();
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            runtime
                .serve_cached(&CachedRangeRequest {
                    object: object.clone(),
                    version: Version::new("origin-v2"),
                    offset: 1,
                    len: 4,
                })
                .await
                .unwrap(),
            Bytes::from_static(b"atew")
        );
        let wrong_version = runtime
            .serve_cached(&CachedRangeRequest {
                object: object.clone(),
                version: Version::new("other"),
                offset: 0,
                len: 1,
            })
            .await
            .unwrap_err();
        assert!(wrong_version.downcast_ref::<CacheMiss>().is_some());
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);

        let tail = CachedBlockPutRequest {
            block: BlockId::new(object.clone(), 8, 8, Version::new("origin-v2")),
            object_len: 11,
            body_len: 3,
        };
        runtime
            .admit_cached_block(&tail, Bytes::from_static(b"end"))
            .await
            .unwrap();
        assert_eq!(
            runtime
                .serve_cached(&CachedRangeRequest {
                    object: object.clone(),
                    version: Version::new("origin-v2"),
                    offset: 8,
                    len: 3,
                })
                .await
                .unwrap(),
            Bytes::from_static(b"end")
        );

        let invalid = [
            CachedBlockPutRequest {
                block: BlockId::new(object.clone(), 1, 8, Version::new("misaligned")),
                object_len: 9,
                body_len: 8,
            },
            CachedBlockPutRequest {
                block: BlockId::new(object.clone(), 8, 8, Version::new("partial")),
                object_len: 16,
                body_len: 7,
            },
            CachedBlockPutRequest {
                block: BlockId::new(object.clone(), 0, 4, Version::new("wrong-size")),
                object_len: 4,
                body_len: 4,
            },
        ];
        for request in invalid {
            assert!(runtime
                .admit_cached_block(&request, Bytes::from(vec![0; request.body_len as usize]))
                .await
                .is_err());
            assert!(runtime
                .serve_cached(&CachedRangeRequest {
                    object: object.clone(),
                    version: request.block.version,
                    offset: request.block.offset,
                    len: 1,
                })
                .await
                .is_err());
        }
        assert_eq!(runtime.block_count(), 2);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn serve_sendfile_serves_a_mid_block_subrange() {
        // A sub-range that does not start at 0 must open an fd at the right
        // offset, so the handle covers exactly [offset, offset+len).
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let runtime = runtime(Arc::clone(&backend), WorkerMetrics::new(1024), &root);

        // Warm the block (returns b"abcdefgh").
        let _ = runtime.serve(&request("ok")).await.unwrap();
        // Request bytes [3, 7) of the same block: "defg".
        let req = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "ok"),
            offset: 3,
            len: 4,
        };
        let outcome = runtime.serve(&req).await.unwrap();
        assert_eq!(read_handle(outcome), b"defg");
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn serve_falls_back_to_bytes_across_block_boundary() {
        // A read spanning two blocks cannot be a single-fd sendfile; it must
        // stitch in memory and return Bytes even when both blocks are resident.
        let root = tmp_root();
        let runtime = runtime_with(
            Arc::new(RampBackend { block_size: 8 }),
            WorkerMetrics::new(1024),
            &root,
            8,
        );
        // [6, 14) spans block0 [0,8) and block1 [8,16).
        let req = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "ramp"),
            offset: 6,
            len: 8,
        };
        match runtime.serve(&req).await.unwrap() {
            ServeOutcome::Bytes(b) => assert_eq!(b, expected(6, 8)),
            ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
                panic!("boundary-spanning read must be Bytes")
            }
        }
        std::fs::remove_dir_all(root).ok();
    }

    /// A backend whose block content is deterministic per absolute offset, so a
    /// stitched multi-block read can be verified byte-for-byte.
    struct RampBackend {
        block_size: u64,
    }
    #[async_trait]
    impl BackendStore for RampBackend {
        async fn fetch_range(&self, _object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
            // Return one block worth of bytes starting at `offset`; byte i has
            // value (offset + i) % 251 (prime, so no accidental alignment).
            let n = len.min(self.block_size) as usize;
            let buf: Vec<u8> = (0..n).map(|i| ((offset + i as u64) % 251) as u8).collect();
            Ok(Bytes::from(buf))
        }

        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            expect_test_version(if_match, "v1")?;
            self.fetch_range(object, offset, len).await
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            Ok(ObjectStat {
                len: u64::MAX,
                version: Version::new("v1"),
            })
        }
    }

    struct CountingRampBackend {
        block_size: u64,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl BackendStore for CountingRampBackend {
        async fn fetch_range(&self, _object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let n = len.min(self.block_size) as usize;
            let buf: Vec<u8> = (0..n).map(|i| ((offset + i as u64) % 251) as u8).collect();
            Ok(Bytes::from(buf))
        }

        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            expect_test_version(if_match, "v1")?;
            self.fetch_range(object, offset, len).await
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            Ok(ObjectStat {
                len: u64::MAX,
                version: Version::new("v1"),
            })
        }
    }

    fn expected(offset: u64, len: u64) -> Bytes {
        Bytes::from(
            (0..len)
                .map(|i| ((offset + i) % 251) as u8)
                .collect::<Vec<u8>>(),
        )
    }

    fn runtime_with<B: BackendStore + 'static>(
        backend: Arc<B>,
        metrics: WorkerMetrics,
        root: &PathBuf,
        block_size: u32,
    ) -> WorkerRuntime {
        WorkerRuntime::new(
            WholeBlockStore::open(root).unwrap(),
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend,
            block_size,
            0,
            metrics,
        )
        // Default to always-resolve so version-sensitivity assertions are not
        // masked by the version cache; caching is exercised explicitly below.
        .with_version_ttl(Duration::ZERO)
    }

    struct StreamPutBackend {
        uploaded: std::sync::Mutex<Option<(u64, u8)>>,
    }

    #[async_trait]
    impl BackendStore for StreamPutBackend {
        async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
            Ok(Bytes::new())
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            Ok(ObjectStat {
                len: 0,
                version: Version::new("stream-v1"),
            })
        }

        async fn put_file(&self, _object: &ObjectId, path: &Path, len: u64) -> Result<Version> {
            let file = std::fs::File::open(path).unwrap();
            let mut tail = [0u8; 1];
            file.read_exact_at(&mut tail, len - 1).unwrap();
            *self.uploaded.lock().unwrap() = Some((len, tail[0]));
            Ok(Version::new("stream-v1"))
        }
    }

    #[tokio::test]
    async fn large_staged_write_streams_without_entering_single_block_cache() {
        let root = tmp_root();
        let backend = Arc::new(StreamPutBackend {
            uploaded: std::sync::Mutex::new(None),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = runtime_with(Arc::clone(&backend), metrics.clone(), &root, 8);
        let staged = tempfile::NamedTempFile::new().unwrap();
        staged.as_file().set_len(4097).unwrap();
        staged.as_file().write_all_at(b"x", 4096).unwrap();
        let object = ObjectId::new(Backend::S3, "bucket", "large.bin");

        let version = runtime
            .write_object_file(&object, staged.path(), 4097)
            .await
            .unwrap();

        assert_eq!(version, Version::new("stream-v1"));
        assert_eq!(*backend.uploaded.lock().unwrap(), Some((4097, b'x')));
        assert_eq!(runtime.block_count(), 0);
        assert!(metrics
            .render()
            .contains("talon_worker_backend_write_bytes_total{backend=\"azure\"} 4097"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn cross_block_read_stitches_multiple_blocks() {
        // block_size 8; read [6, 14) spans blocks [0,8) and [8,16), so it must
        // stitch two per-block fetches into one 8-byte contiguous result.
        let root = tmp_root();
        let runtime = runtime_with(
            Arc::new(RampBackend { block_size: 8 }),
            WorkerMetrics::new(1024),
            &root,
            8,
        );
        let req = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "ramp"),
            offset: 6,
            len: 8,
        };
        let got = runtime.serve_range(&req).await.unwrap();
        assert_eq!(got.len(), 8);
        assert_eq!(got, expected(6, 8));
        assert_eq!(runtime.block_count(), 2);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn read_spanning_three_blocks_is_contiguous() {
        let root = tmp_root();
        let runtime = runtime_with(
            Arc::new(RampBackend { block_size: 8 }),
            WorkerMetrics::new(1024),
            &root,
            8,
        );
        // [4, 22): tail of block0, all of block1, head of block2.
        let req = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "ramp"),
            offset: 4,
            len: 18,
        };
        let got = runtime.serve_range(&req).await.unwrap();
        assert_eq!(got, expected(4, 18));
        assert_eq!(runtime.block_count(), 3);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn single_block_read_still_works() {
        let root = tmp_root();
        let runtime = runtime_with(
            Arc::new(RampBackend { block_size: 8 }),
            WorkerMetrics::new(1024),
            &root,
            8,
        );
        let req = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "ramp"),
            offset: 2,
            len: 4,
        };
        let got = runtime.serve_range(&req).await.unwrap();
        assert_eq!(got, expected(2, 4));
        assert_eq!(runtime.block_count(), 1);
        std::fs::remove_dir_all(root).ok();
    }

    /// A backend that counts calls and is slow enough that concurrent misses
    /// overlap, so the dedup path is actually exercised.
    struct SlowCountingBackend {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl BackendStore for SlowCountingBackend {
        async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            Ok(Bytes::from_static(b"abcdefgh"))
        }

        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            expect_test_version(if_match, "v1")?;
            self.fetch_range(object, offset, len).await
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            Ok(ObjectStat {
                len: 8,
                version: Version::new("v1"),
            })
        }
    }

    #[tokio::test]
    async fn concurrent_misses_trigger_a_single_backend_fetch() {
        // Many simultaneous misses for the same block must dedup to one backend
        // fetch; the followers wait for the leader and serve from cache (#113).
        let root = tmp_root();
        let calls = Arc::new(AtomicUsize::new(0));
        let backend = Arc::new(SlowCountingBackend {
            calls: Arc::clone(&calls),
        });
        let runtime = Arc::new(runtime_with(backend, WorkerMetrics::new(1024), &root, 8));

        let mut tasks = Vec::new();
        for _ in 0..16 {
            let runtime = Arc::clone(&runtime);
            tasks.push(tokio::spawn(async move {
                runtime.serve_range(&request("ok")).await.unwrap()
            }));
        }
        for t in tasks {
            assert_eq!(t.await.unwrap(), Bytes::from_static(b"abcd"));
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "concurrent misses must dedup to one backend fetch"
        );
        assert_eq!(runtime.block_count(), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn backend_error_is_counted_and_clears_inflight_state() {
        let root = tmp_root();
        let backend = Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        });
        let metrics = WorkerMetrics::new(1024);
        let runtime = runtime(backend, metrics.clone(), &root);

        assert!(runtime.serve_range(&request("failure")).await.is_err());
        assert_eq!(runtime.inflight_loads(), 0);
        assert!(metrics
            .render()
            .contains("talon_worker_backend_fetch_errors_total{backend=\"azure\"} 1"));
        std::fs::remove_dir_all(root).ok();
    }

    fn tmp_root() -> PathBuf {
        let mut hasher = DefaultHasher::new();
        SystemTime::now().hash(&mut hasher);
        std::thread::current().id().hash(&mut hasher);
        std::env::temp_dir().join(format!(
            "talon-runtime-{}-{}",
            std::process::id(),
            hasher.finish()
        ))
    }

    /// A backend whose reported version and body are swappable at runtime, and
    /// which counts fetches, so a source "overwrite" can be simulated.
    struct VersionedBackend {
        version: std::sync::Mutex<String>,
        body: std::sync::Mutex<Bytes>,
        fetches: AtomicUsize,
    }

    #[async_trait]
    impl BackendStore for VersionedBackend {
        async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            Ok(self.body.lock().unwrap().clone())
        }

        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            let current = self.version.lock().unwrap().clone();
            expect_test_version(if_match, &current)?;
            self.fetch_range(object, offset, len).await
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            Ok(ObjectStat {
                len: self.body.lock().unwrap().len() as u64,
                version: Version::new(self.version.lock().unwrap().clone()),
            })
        }
    }

    #[tokio::test]
    async fn overwrite_at_source_invalidates_stale_cache() {
        // First read caches under version "v1". The source is then overwritten
        // (new etag "v2" + new bytes); the next read must resolve the new
        // version, miss the stale block, and serve the fresh bytes (issue #119).
        let root = tmp_root();
        let backend = Arc::new(VersionedBackend {
            version: std::sync::Mutex::new("v1".into()),
            body: std::sync::Mutex::new(Bytes::from_static(b"old-data")),
            fetches: AtomicUsize::new(0),
        });
        let runtime = runtime_with(Arc::clone(&backend), WorkerMetrics::new(1024), &root, 8);

        let first = runtime.serve_range(&request("obj")).await.unwrap();
        assert_eq!(first, Bytes::from_static(b"old-"));
        assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);

        // A second read of the same version is a cache hit (no new fetch).
        let _ = runtime.serve_range(&request("obj")).await.unwrap();
        assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);

        // Overwrite the source: new version + new content.
        *backend.version.lock().unwrap() = "v2".into();
        *backend.body.lock().unwrap() = Bytes::from_static(b"new-data");

        let after = runtime.serve_range(&request("obj")).await.unwrap();
        assert_eq!(after, Bytes::from_static(b"new-"), "must serve fresh bytes");
        assert_eq!(
            backend.fetches.load(Ordering::SeqCst),
            2,
            "overwrite must trigger a fresh backend fetch, not serve the stale block"
        );
        // The superseded v1 block is evicted on commit of v2, so only the fresh
        // version remains resident — version churn no longer accumulates stale
        // .blk files (issue #159).
        assert_eq!(runtime.block_count(), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn source_overwrite_replaces_old_version_in_both_tiers() {
        let root = tmp_root();
        let backend = Arc::new(VersionedBackend {
            version: std::sync::Mutex::new("v1".into()),
            body: std::sync::Mutex::new(Bytes::from_static(b"old-data")),
            fetches: AtomicUsize::new(0),
        });
        let runtime = WorkerRuntime::new_with_l1(
            WholeBlockStore::open(&root).unwrap(),
            None,
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            Arc::clone(&backend) as Arc<dyn BackendStore>,
            8,
            1024,
            16,
            4,
            WorkerMetrics::new(1024),
        )
        .with_version_ttl(Duration::ZERO);

        let full_request = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "versioned"),
            offset: 0,
            len: 8,
        };
        assert_eq!(
            runtime.serve_range(&full_request).await.unwrap(),
            Bytes::from_static(b"old-data")
        );
        assert_eq!(runtime.block_count(), 1);
        assert_eq!(runtime.l1_page_count(), 2);

        *backend.version.lock().unwrap() = "v2".into();
        *backend.body.lock().unwrap() = Bytes::from_static(b"new-data");
        assert_eq!(
            runtime.serve_range(&full_request).await.unwrap(),
            Bytes::from_static(b"new-data")
        );
        assert_eq!(runtime.block_count(), 1, "old L2 version must be removed");
        assert_eq!(runtime.l1_page_count(), 2, "old L1 pages must be removed");
        assert_eq!(runtime.l1_resident_bytes(), 8);
        std::fs::remove_dir_all(root).ok();
    }

    struct MutableBackend {
        body: std::sync::Mutex<Option<Bytes>>,
        version: std::sync::Mutex<String>,
        fetches: AtomicUsize,
        puts: AtomicUsize,
        deletes: AtomicUsize,
    }

    #[async_trait]
    impl BackendStore for MutableBackend {
        async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            self.body
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| Error::NotFound("deleted".into()))
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            let body = self.body.lock().unwrap();
            let body = body
                .as_ref()
                .ok_or_else(|| Error::NotFound("deleted".into()))?;
            Ok(ObjectStat {
                len: body.len() as u64,
                version: Version::new(self.version.lock().unwrap().clone()),
            })
        }

        async fn put(&self, _object: &ObjectId, body: Bytes) -> Result<Version> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            *self.body.lock().unwrap() = Some(body);
            *self.version.lock().unwrap() = "written-v2".into();
            Ok(Version::new("written-v2"))
        }

        async fn delete(&self, _object: &ObjectId) -> Result<()> {
            self.deletes.fetch_add(1, Ordering::SeqCst);
            *self.body.lock().unwrap() = None;
            Ok(())
        }
    }

    #[tokio::test]
    async fn write_through_populates_l1_and_l2_then_delete_invalidates_both() {
        let root = tmp_root();
        let backend = Arc::new(MutableBackend {
            body: std::sync::Mutex::new(Some(Bytes::from_static(b"old-data"))),
            version: std::sync::Mutex::new("v1".into()),
            fetches: AtomicUsize::new(0),
            puts: AtomicUsize::new(0),
            deletes: AtomicUsize::new(0),
        });
        let runtime = WorkerRuntime::new_with_l1(
            WholeBlockStore::open(&root).unwrap(),
            None,
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            Arc::clone(&backend) as Arc<dyn BackendStore>,
            8,
            1024,
            16,
            4,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "container", "mutable");

        assert_eq!(
            runtime
                .write_object(&object, Bytes::from_static(b"new-data"))
                .await
                .unwrap(),
            Version::new("written-v2")
        );
        assert_eq!(backend.puts.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.block_count(), 1);
        assert_eq!(runtime.l1_page_count(), 2);

        assert_eq!(
            runtime
                .serve_range(&RangeRequest {
                    object: object.clone(),
                    offset: 0,
                    len: 8,
                })
                .await
                .unwrap(),
            Bytes::from_static(b"new-data")
        );
        assert_eq!(
            backend.fetches.load(Ordering::SeqCst),
            0,
            "read-after-write must be an L1 hit"
        );

        runtime.delete_object(&object).await.unwrap();
        assert_eq!(backend.deletes.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.block_count(), 0);
        assert_eq!(runtime.l1_page_count(), 0);
        assert_eq!(runtime.l1_resident_bytes(), 0);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn missing_version_is_refused_not_cached_under_placeholder() {
        let root = tmp_root();
        let backend = Arc::new(VersionedBackend {
            version: std::sync::Mutex::new("   ".into()), // blank/whitespace etag
            body: std::sync::Mutex::new(Bytes::from_static(b"data")),
            fetches: AtomicUsize::new(0),
        });
        let runtime = runtime_with(Arc::clone(&backend), WorkerMetrics::new(1024), &root, 8);

        let err = runtime.serve_range(&request("obj")).await.unwrap_err();
        assert!(err.to_string().contains("no version"), "{err}");
        // Nothing was fetched or cached without a version.
        assert_eq!(backend.fetches.load(Ordering::SeqCst), 0);
        assert_eq!(runtime.block_count(), 0);
        std::fs::remove_dir_all(root).ok();
    }

    /// A backend that counts HEADs and, when `enforce_precondition` is set, fails
    /// a fetch carrying a stale `If-Match` with [`Error::VersionMismatch`] — the
    /// 412 the real backends map — so the retry-on-mismatch path is exercised.
    struct CondBackend {
        version: std::sync::Mutex<String>,
        body: std::sync::Mutex<Bytes>,
        heads: AtomicUsize,
        fetches: AtomicUsize,
        enforce_precondition: bool,
    }

    #[async_trait]
    impl BackendStore for CondBackend {
        async fn fetch_range(&self, _object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            let body = self.body.lock().unwrap();
            let start = (offset as usize).min(body.len());
            let end = start.saturating_add(len as usize).min(body.len());
            Ok(body.slice(start..end))
        }

        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            if self.enforce_precondition {
                if let Some(expected) = if_match {
                    let current = self.version.lock().unwrap().clone();
                    if expected.as_str() != current {
                        return Err(Error::VersionMismatch {
                            expected: expected.0.clone(),
                            found: current,
                        });
                    }
                }
            }
            self.fetch_range(object, offset, len).await
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            self.heads.fetch_add(1, Ordering::SeqCst);
            Ok(ObjectStat {
                len: self.body.lock().unwrap().len() as u64,
                version: Version::new(self.version.lock().unwrap().clone()),
            })
        }
    }

    fn cond_runtime(
        backend: Arc<CondBackend>,
        root: &PathBuf,
        ttl: Duration,
        paged: bool,
    ) -> WorkerRuntime {
        WorkerRuntime::new_with_l1(
            WholeBlockStore::open(root).unwrap(),
            paged.then(|| PagedBlockStore::open(root.join("paged"), 4).unwrap()),
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend as Arc<dyn BackendStore>,
            8,
            0,
            0,
            0,
            WorkerMetrics::new(1024),
        )
        .with_version_ttl(ttl)
    }

    #[tokio::test]
    async fn warm_read_within_ttl_skips_the_head() {
        // With a live version-cache TTL, a warm cache hit must not pay a backend
        // HEAD per read — only the first read resolves the version (issue #163).
        let root = tmp_root();
        let backend = Arc::new(CondBackend {
            version: std::sync::Mutex::new("v1".into()),
            body: std::sync::Mutex::new(Bytes::from_static(b"abcdefgh")),
            heads: AtomicUsize::new(0),
            fetches: AtomicUsize::new(0),
            enforce_precondition: false,
        });
        let runtime = cond_runtime(Arc::clone(&backend), &root, Duration::from_secs(60), false);

        for _ in 0..3 {
            let _ = runtime.serve_range(&request("obj")).await.unwrap();
        }
        assert_eq!(
            backend.heads.load(Ordering::SeqCst),
            1,
            "warm reads within the TTL must reuse the cached version, not re-HEAD"
        );
        assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn precondition_failure_reresolves_and_retries_once() {
        // Read block0 first: resolves+caches version v1 and caches block0. The
        // source is then overwritten to v2 while the version cache still holds
        // v1. A read of block1 (not yet cached) is a miss that issues an
        // If-Match(v1) GET, which fails the precondition (412 -> VersionMismatch)
        // because the object is now v2. The runtime must invalidate the cached
        // version, re-resolve v2, and retry so it commits the fresh bytes under
        // the v2 key rather than surfacing the error (issue #163 TOCTOU).
        let root = tmp_root();
        let backend = Arc::new(CondBackend {
            version: std::sync::Mutex::new("v1".into()),
            body: std::sync::Mutex::new(Bytes::from_static(b"old-old-old-old-")),
            heads: AtomicUsize::new(0),
            fetches: AtomicUsize::new(0),
            enforce_precondition: true,
        });
        let runtime = cond_runtime(Arc::clone(&backend), &root, Duration::from_secs(60), false);

        // block0 (offset 0): resolves v1, caches block0 under v1.
        let obj = ObjectId::new(Backend::Azure, "container", "obj");
        let read = |offset| RangeRequest {
            object: obj.clone(),
            offset,
            len: 4,
        };
        let first = runtime.serve_range(&read(0)).await.unwrap();
        assert_eq!(first, Bytes::from_static(b"old-"));

        // Overwrite the source; the version cache still holds v1.
        *backend.version.lock().unwrap() = "v2".into();
        *backend.body.lock().unwrap() = Bytes::from_static(b"new-new-new-new-");

        // block1 (offset 8): a miss under the stale cached v1 -> If-Match(v1)
        // 412 -> re-resolve v2 -> refetch. Must serve the fresh v2 bytes.
        let after = runtime.serve_range(&read(8)).await.unwrap();
        assert_eq!(
            after,
            Bytes::from_static(b"new-"),
            "must re-resolve and serve fresh bytes after a precondition failure"
        );
        std::fs::remove_dir_all(root).ok();
    }

    async fn assert_version_pinned_read_never_switches(paged: bool) {
        let root = tmp_root();
        let backend = Arc::new(CondBackend {
            version: std::sync::Mutex::new("v1".into()),
            body: std::sync::Mutex::new(Bytes::from_static(b"old-old-old-old-")),
            heads: AtomicUsize::new(0),
            fetches: AtomicUsize::new(0),
            enforce_precondition: true,
        });
        let runtime = cond_runtime(Arc::clone(&backend), &root, Duration::from_secs(60), paged);
        let missing_offset = if paged { 4 } else { 8 };
        let object = ObjectId::new(Backend::Azure, "container", "obj");
        let request = |offset| RangeRequest {
            object: object.clone(),
            offset,
            len: 4,
        };
        let version_v1 = Version::new("v1");

        let first = runtime
            .serve_versioned(&request(0), &version_v1, 16)
            .await
            .unwrap();
        assert!(matches!(
            first,
            ServeOutcome::Bytes(ref bytes) if bytes == &Bytes::from_static(b"old-")
        ));
        assert_eq!(backend.heads.load(Ordering::SeqCst), 0);

        *backend.version.lock().unwrap() = "v2".into();
        *backend.body.lock().unwrap() = Bytes::from_static(b"new-new-new-new-");

        let cached = runtime
            .serve_versioned(&request(0), &version_v1, 16)
            .await
            .unwrap();
        let handles = match cached {
            ServeOutcome::Sendfile(handle) => vec![handle],
            ServeOutcome::SendfileMany(handles) => handles,
            ServeOutcome::Bytes(_) => panic!("expected a resident cache hit"),
        };
        let mut cached_bytes = Vec::new();
        for handle in handles {
            use std::os::unix::fs::FileExt;
            let file = std::fs::File::from(handle.fd.try_clone().unwrap());
            let mut bytes = vec![0; handle.len as usize];
            file.read_exact_at(&mut bytes, handle.offset).unwrap();
            cached_bytes.extend(bytes);
        }
        assert_eq!(cached_bytes, b"old-");
        assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);

        let error = runtime
            .serve_versioned(&request(missing_offset), &version_v1, 16)
            .await
            .err()
            .expect("a pinned read must not refresh to v2");
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::VersionMismatch { expected, found })
                if expected == "v1" && found == "v2"
        ));
        assert_eq!(
            backend.heads.load(Ordering::SeqCst),
            0,
            "cached metadata must not be refreshed to another generation"
        );

        let current = runtime.serve(&request(missing_offset)).await.unwrap();
        assert!(matches!(
            current,
            ServeOutcome::Bytes(ref bytes) if bytes == &Bytes::from_static(b"new-")
        ));
        assert_eq!(backend.heads.load(Ordering::SeqCst), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn unchecked_version_skips_etag_match_but_preserves_tail_caching() {
        for paged in [false, true] {
            let root = tmp_root();
            let backend = Arc::new(CondBackend {
                version: std::sync::Mutex::new("v2".into()),
                body: std::sync::Mutex::new(Bytes::from_static(b"abcdefghijk")),
                heads: AtomicUsize::new(0),
                fetches: AtomicUsize::new(0),
                enforce_precondition: true,
            });
            let runtime = cond_runtime(backend.clone(), &root, Duration::from_secs(60), paged);
            let request = RangeRequest {
                object: ObjectId::new(Backend::Azure, "container", "obj"),
                offset: 8,
                len: 3,
            };
            let version = Version::new(UNCHECKED_VERSION);
            let first = runtime
                .serve_versioned(&request, &version, 11)
                .await
                .unwrap();
            assert!(matches!(first, ServeOutcome::Bytes(ref bytes) if bytes.as_ref() == b"ijk"));
            let cached = runtime
                .serve_versioned(&request, &version, 11)
                .await
                .unwrap();
            assert_eq!(read_handle(cached), b"ijk");
            assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);
            assert_eq!(backend.heads.load(Ordering::SeqCst), 0);
            assert_eq!(runtime.logical_resident_bytes(), 3);

            // Only the exact reserved token bypasses the version comparison.
            for ordinary in ["v1", "__talon_unchecked__ "] {
                let error = runtime
                    .serve_versioned(&request, &Version::new(ordinary), 11)
                    .await
                    .err()
                    .expect("ordinary versions must still match");
                assert!(matches!(
                    error.downcast_ref::<Error>(),
                    Some(Error::VersionMismatch { .. })
                ));
            }
            assert_eq!(backend.heads.load(Ordering::SeqCst), 0);
            std::fs::remove_dir_all(root).ok();
        }
    }

    #[tokio::test]
    async fn version_pinned_whole_read_never_switches_to_a_newer_generation() {
        assert_version_pinned_read_never_switches(false).await;
    }

    #[tokio::test]
    async fn version_pinned_paged_read_never_switches_to_a_newer_generation() {
        assert_version_pinned_read_never_switches(true).await;
    }

    #[tokio::test]
    async fn version_pinned_paged_miss_rejects_a_shorter_replacement_without_head() {
        let root = tmp_root();
        let backend = Arc::new(CondBackend {
            version: std::sync::Mutex::new("v2".into()),
            body: std::sync::Mutex::new(Bytes::from_static(b"new-")),
            heads: AtomicUsize::new(0),
            fetches: AtomicUsize::new(0),
            enforce_precondition: true,
        });
        let runtime = cond_runtime(Arc::clone(&backend), &root, Duration::from_secs(60), true);
        // The replacement is shorter than this old-generation range. Its size
        // must not turn the read into a successful short read or seed old metadata.
        let request = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "obj"),
            offset: 8,
            len: 4,
        };
        let error = runtime
            .serve_versioned(&request, &Version::new("v1"), 16)
            .await
            .err()
            .expect("a changed origin must fail the pinned read");
        assert!(
            matches!(error.downcast_ref::<Error>(), Some(Error::VersionMismatch { expected, found })
            if expected == "v1" && found == "v2")
        );
        assert_eq!(backend.fetches.load(Ordering::SeqCst), 0);
        assert_eq!(backend.heads.load(Ordering::SeqCst), 0);
        assert!(runtime
            .serve_cached(&CachedRangeRequest {
                object: request.object,
                version: Version::new("v1"),
                offset: 8,
                len: 4,
            })
            .await
            .is_err());
        std::fs::remove_dir_all(root).ok();
    }

    struct UnguardedBackend {
        fetches: AtomicUsize,
    }

    #[async_trait]
    impl BackendStore for UnguardedBackend {
        async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            Ok(Bytes::from_static(b"new-data"))
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            Ok(ObjectStat {
                len: 8,
                version: Version::new("v2"),
            })
        }
    }

    #[tokio::test]
    async fn version_pinned_miss_fails_closed_when_backend_cannot_enforce_it() {
        let root = tmp_root();
        let backend = Arc::new(UnguardedBackend {
            fetches: AtomicUsize::new(0),
        });
        let runtime = runtime_with(Arc::clone(&backend), WorkerMetrics::new(1024), &root, 8);

        let error = runtime
            .serve_versioned(&request("obj"), &Version::new("v1"), 8)
            .await
            .err()
            .expect("an unguarded backend must not return newer bytes");
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::Unsupported(message))
                if message.contains("version-conditional read")
        ));
        assert_eq!(backend.fetches.load(Ordering::SeqCst), 0);
        assert_eq!(runtime.block_count(), 0);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn capacity_enforcement_evicts_coldest_blocks() {
        // Each distinct object is one 8-byte block. With room for two allocated files, reading
        // three distinct objects must leave only two resident: committing the
        // third evicts the coldest block back under capacity (issue #159).
        let root = tmp_root();
        let backend = Arc::new(RampBackend { block_size: 8 });
        let metrics = WorkerMetrics::new(1024);
        let runtime = WorkerRuntime::new(
            WholeBlockStore::open(&root).unwrap(),
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            Arc::clone(&backend) as Arc<dyn BackendStore>,
            8,
            2 * disk_unit(), // capacity: two allocated data files
            metrics.clone(),
        );

        let read = |name: &str| RangeRequest {
            object: ObjectId::new(Backend::Azure, "c", name),
            offset: 0,
            len: 8,
        };
        // Read three distinct objects; their disk allocations exceed the cap.
        for name in ["a", "b", "c"] {
            let _ = runtime.serve_range(&read(name)).await.unwrap();
        }
        // Only two allocated files fit under the cap.
        assert_eq!(runtime.block_count(), 2, "cache must stay under capacity");
        assert_eq!(runtime.resident_bytes(), 2 * disk_unit());
        // At least one eviction was recorded.
        assert!(metrics.render().contains("talon_worker_evictions_total 1"));
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn zero_capacity_disables_eviction() {
        // capacity_bytes == 0 means unbounded: no block is ever evicted.
        let root = tmp_root();
        let backend = Arc::new(RampBackend { block_size: 8 });
        let runtime = WorkerRuntime::new(
            WholeBlockStore::open(&root).unwrap(),
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            Arc::clone(&backend) as Arc<dyn BackendStore>,
            8,
            0,
            WorkerMetrics::new(1024),
        );
        for name in ["a", "b", "c", "d"] {
            let req = RangeRequest {
                object: ObjectId::new(Backend::Azure, "c", name),
                offset: 0,
                len: 8,
            };
            let _ = runtime.serve_range(&req).await.unwrap();
        }
        assert_eq!(runtime.block_count(), 4, "no eviction with zero capacity");
        std::fs::remove_dir_all(root).ok();
    }

    // ---- paged L2 -------------------------------------------------------

    /// A backend recording every `(offset, len)` fetched, so a test can assert
    /// that a paged miss pulled only the pages it needed.
    struct PagedRampBackend {
        object_len: u64,
        ranges: Mutex<Vec<(u64, u64)>>,
        fetch_barrier: Mutex<Option<Arc<tokio::sync::Barrier>>>,
        fetch_delay: Duration,
        active_fetches: AtomicUsize,
        peak_fetches: AtomicUsize,
    }

    impl PagedRampBackend {
        fn new(object_len: u64) -> Self {
            Self {
                object_len,
                ranges: Mutex::new(Vec::new()),
                fetch_barrier: Mutex::new(None),
                fetch_delay: Duration::ZERO,
                active_fetches: AtomicUsize::new(0),
                peak_fetches: AtomicUsize::new(0),
            }
        }

        fn with_fetch_delay(mut self, delay: Duration) -> Self {
            self.fetch_delay = delay;
            self
        }

        fn ranges(&self) -> Vec<(u64, u64)> {
            self.ranges.lock().unwrap().clone()
        }

        fn fetched_bytes(&self) -> u64 {
            self.ranges.lock().unwrap().iter().map(|(_, l)| l).sum()
        }

        fn reset_peak_fetches(&self) {
            self.peak_fetches.store(0, Ordering::SeqCst);
        }

        fn peak_fetches(&self) -> usize {
            self.peak_fetches.load(Ordering::SeqCst)
        }

        /// Make the next two fetches wait with the caller at a three-party
        /// barrier. This lets tests prove two independent page runs are polled
        /// concurrently, rather than merely producing the same final bytes.
        fn pause_two_fetches(&self) -> Arc<tokio::sync::Barrier> {
            let barrier = Arc::new(tokio::sync::Barrier::new(3));
            *self.fetch_barrier.lock().unwrap() = Some(Arc::clone(&barrier));
            barrier
        }
    }

    #[async_trait]
    impl BackendStore for PagedRampBackend {
        async fn fetch_range(&self, _object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
            self.ranges.lock().unwrap().push((offset, len));
            let barrier = self.fetch_barrier.lock().unwrap().clone();
            if let Some(barrier) = barrier {
                barrier.wait().await;
            }
            let active = self.active_fetches.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak_fetches.fetch_max(active, Ordering::SeqCst);
            tokio::time::sleep(self.fetch_delay).await;
            self.active_fetches.fetch_sub(1, Ordering::SeqCst);
            let end = (offset + len).min(self.object_len);
            let n = end.saturating_sub(offset) as usize;
            Ok(Bytes::from(
                (0..n)
                    .map(|i| ((offset + i as u64) % 251) as u8)
                    .collect::<Vec<u8>>(),
            ))
        }

        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            expect_test_version(if_match, "v1")?;
            self.fetch_range(object, offset, len).await
        }

        async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
            Ok(ObjectStat {
                len: self.object_len,
                version: Version::new("v1"),
            })
        }
    }

    /// Build a paged-mode runtime: `block_size`-byte blocks split into
    /// `page_size`-byte pages, L1 disabled so L2 behavior is observable.
    fn paged_runtime<B: BackendStore + 'static>(
        backend: Arc<B>,
        root: &Path,
        block_size: u32,
        page_size: u32,
        capacity_bytes: u64,
        metrics: WorkerMetrics,
    ) -> WorkerRuntime {
        WorkerRuntime::new_with_l1(
            WholeBlockStore::open(root.join("whole")).unwrap(),
            Some(PagedBlockStore::open(root.join("paged"), page_size).unwrap()),
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend,
            block_size,
            capacity_bytes.div_ceil(u64::from(page_size)) * disk_unit(),
            0,
            0,
            metrics,
        )
        .with_version_ttl(Duration::ZERO)
    }

    fn req(object: &ObjectId, offset: u64, len: u64) -> RangeRequest {
        RangeRequest {
            object: object.clone(),
            offset,
            len,
        }
    }

    #[tokio::test]
    async fn a_point_read_fetches_one_page_not_the_whole_block() {
        let root = tmp_root();
        // 1 KiB blocks, 64-byte pages: a 16-page block.
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        // Read 8 bytes in the middle of page 5 of block 0.
        let got = runtime
            .serve_range(&req(&object, 5 * 64 + 8, 8))
            .await
            .unwrap();

        assert_eq!(got, expected(5 * 64 + 8, 8));
        // Exactly one page fetched — not the 1 KiB block.
        assert_eq!(backend.ranges(), vec![(5 * 64, 64)]);
        assert_eq!(backend.fetched_bytes(), 64);
        // Only that page is resident; logical payload remains 64 bytes.
        assert_eq!(runtime.logical_resident_bytes(), 64);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn a_second_read_of_the_same_page_hits_cache() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        let first = runtime.serve_range(&req(&object, 100, 16)).await.unwrap();
        let second = runtime.serve_range(&req(&object, 100, 16)).await.unwrap();

        assert_eq!(first, expected(100, 16));
        assert_eq!(second, first);
        // The second read touched the same page; no new backend traffic.
        assert_eq!(backend.ranges().len(), 1);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn a_read_spanning_pages_stitches_them_with_one_coalesced_fetch() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        // Straddle the page 1/2/3 boundaries: from mid-page-1 to mid-page-3.
        let got = runtime
            .serve_range(&req(&object, 64 + 32, 128))
            .await
            .unwrap();

        assert_eq!(got, expected(64 + 32, 128));
        assert_eq!(backend.ranges(), vec![(64, 192)]);
        assert_eq!(runtime.logical_resident_bytes(), 3 * 64);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn a_cached_page_breaks_coalesced_miss_runs() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        // Warm the middle page first. The two misses around it must remain
        // separate so this request does not redownload the resident page.
        runtime.serve_range(&req(&object, 128, 1)).await.unwrap();
        let fetches_before = backend.ranges().len();
        let got = runtime.serve_range(&req(&object, 64, 192)).await.unwrap();

        assert_eq!(got, expected(64, 192));
        let mut new_ranges = backend.ranges()[fetches_before..].to_vec();
        new_ranges.sort();
        assert_eq!(new_ranges, vec![(64, 64), (192, 64)]);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn independent_coalesced_runs_fetch_and_commit_concurrently() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = Arc::new(paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        ));
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        // Page 1 is already resident, splitting the upcoming misses for pages
        // 0 and 2 into separate leader runs.
        runtime.serve_range(&req(&object, 64, 1)).await.unwrap();
        let barrier = backend.pause_two_fetches();
        let read_runtime = Arc::clone(&runtime);
        let read_object = object.clone();
        let read = tokio::spawn(async move {
            read_runtime
                .serve_range(&req(&read_object, 0, 3 * 64))
                .await
        });

        tokio::time::timeout(Duration::from_secs(1), barrier.wait())
            .await
            .expect("the two independent leader runs should start together");
        assert_eq!(read.await.unwrap().unwrap(), expected(0, 3 * 64));
        assert_eq!(runtime.inflight_loads(), 0);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn paged_miss_run_concurrency_caps_peak_backend_fetches() {
        let root = tmp_root();
        let backend =
            Arc::new(PagedRampBackend::new(4096).with_fetch_delay(Duration::from_millis(25)));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        )
        .with_paged_miss_run_concurrency(8);
        let clone = runtime.clone();
        let mut dynamic = crate::dynamic_config::DynamicConfig::default();
        assert!(dynamic.apply_runtime(
            r#""rate_limits" = { "enabled" = false }
"paged_miss_run_concurrency" = 2
"background_scan_batch_size" = 7
"background_delete_batch_size" = 3
"#,
            &runtime
        ));
        assert_eq!(clone.current_paged_miss_run_concurrency(), 2);
        assert_eq!(clone.maintenance_batch_limits(), (7, 3));
        let object = ObjectId::new(Backend::Azure, "bucket", "fragmented-obj");

        // Warm every other page. The seven-page read below therefore has four
        // one-page leader runs (0, 2, 4, 6), enough to exercise the bound.
        for page in [1, 3, 5] {
            runtime
                .serve_range(&req(&object, page * 64, 1))
                .await
                .unwrap();
        }
        backend.reset_peak_fetches();

        let got = runtime.serve_range(&req(&object, 0, 7 * 64)).await.unwrap();

        assert_eq!(got, expected(0, 7 * 64));
        assert_eq!(backend.peak_fetches(), 2);
        assert_eq!(runtime.inflight_loads(), 0);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn a_coalesced_run_ends_at_the_short_final_page() {
        let root = tmp_root();
        // The final page has only 22 bytes (150-byte object, 64-byte pages).
        let backend = Arc::new(PagedRampBackend::new(150));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "short-obj");

        let got = runtime.serve_range(&req(&object, 0, 150)).await.unwrap();

        assert_eq!(got, expected(0, 150));
        assert_eq!(backend.ranges(), vec![(0, 150)]);
        assert_eq!(runtime.logical_resident_bytes(), 150);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn the_last_page_of_a_short_object_is_truncated_not_padded() {
        let root = tmp_root();
        // 100-byte object with 64-byte pages: page 1 holds only 36 bytes.
        let backend = Arc::new(PagedRampBackend::new(100));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        // Ask for more than remains; the read is clamped to EOF.
        let got = runtime.serve_range(&req(&object, 90, 64)).await.unwrap();

        assert_eq!(got, expected(90, 10));
        assert_eq!(backend.ranges(), vec![(64, 36)]);
        // Logical residency excludes padding; capacity charges the allocated file.
        assert_eq!(runtime.logical_resident_bytes(), 36);
        std::fs::remove_dir_all(root).ok();
    }

    async fn assert_whole_probe_does_not_heat_page_zero(use_sendfile: bool) {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            128,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        // Two-page capacity: loading page 2 must evict page 0. Probing the
        // block form while reading other pages must not give page 0 a touch.
        for page in [0, 1, 2, 1] {
            let offset = page * 64;
            let request = req(&object, offset, 8);
            let got = if use_sendfile {
                match runtime.serve(&request).await.unwrap() {
                    ServeOutcome::Bytes(bytes) => bytes.to_vec(),
                    outcome => read_handle(outcome),
                }
            } else {
                runtime.serve_range(&request).await.unwrap().to_vec()
            };
            assert_eq!(got, expected(offset, 8));
        }
        let ranges = backend.ranges();
        assert_eq!(runtime.logical_resident_bytes(), 128);
        std::fs::remove_dir_all(root).unwrap();
        assert_eq!(ranges, vec![(0, 64), (64, 64), (128, 64)]);
    }

    #[tokio::test]
    async fn byte_read_whole_probe_does_not_heat_page_zero() {
        assert_whole_probe_does_not_heat_page_zero(false).await;
    }

    #[tokio::test]
    async fn sendfile_read_whole_probe_does_not_heat_page_zero() {
        assert_whole_probe_does_not_heat_page_zero(true).await;
    }

    #[tokio::test]
    async fn evicting_a_cold_page_leaves_the_blocks_other_pages_intact() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        // Capacity for exactly two 64-byte pages.
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            128,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        // Fill pages 0 and 1, then touch page 0 so page 1 is coldest.
        runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
        runtime.serve_range(&req(&object, 64, 8)).await.unwrap();
        runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
        // Admitting page 2 must evict page 1, the coldest.
        runtime.serve_range(&req(&object, 128, 8)).await.unwrap();

        assert_eq!(
            runtime.resident_bytes(),
            2 * disk_unit(),
            "back under capacity"
        );
        // The block entry survives: page 0 is still a cache hit.
        let before = backend.ranges().len();
        assert_eq!(
            runtime.serve_range(&req(&object, 0, 8)).await.unwrap(),
            expected(0, 8)
        );
        assert_eq!(backend.ranges().len(), before, "page 0 still cached");
        // Page 1 was evicted, so re-reading it costs a fresh fetch.
        assert_eq!(
            runtime.serve_range(&req(&object, 64, 8)).await.unwrap(),
            expected(64, 8)
        );
        assert_eq!(backend.ranges().len(), before + 1, "page 1 refetched");
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn concurrent_reads_of_one_page_trigger_a_single_backend_fetch() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = Arc::new(paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        ));
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        let mut handles = Vec::new();
        for i in 0..8 {
            let runtime = Arc::clone(&runtime);
            let object = object.clone();
            handles.push(tokio::spawn(async move {
                runtime.serve_range(&req(&object, 64 + i, 4)).await.unwrap()
            }));
        }
        for (i, handle) in handles.into_iter().enumerate() {
            assert_eq!(handle.await.unwrap(), expected(64 + i as u64, 4));
        }

        // All eight readers touched page 1; exactly one fetch was issued.
        assert_eq!(backend.ranges(), vec![(64, 64)]);
        assert_eq!(runtime.inflight_loads(), 0);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn a_restart_rebuilds_paged_residency_from_the_page_files_on_disk() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let metrics = WorkerMetrics::new(1024);
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        {
            let runtime = paged_runtime(Arc::clone(&backend), &root, 1024, 64, 0, metrics.clone());
            runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
            runtime.serve_range(&req(&object, 128, 8)).await.unwrap();
        }
        let fetches_before = backend.ranges().len();

        // Restart: a fresh index rebuilt from the on-disk paged cache.
        let paged = PagedBlockStore::open(root.join("paged"), 64).unwrap();
        let index = Arc::new(BlockIndex::new());
        paged.restore_index(&index).unwrap();
        assert_eq!(index.len(), 1, "one paged block on disk");
        assert_eq!(index.page_count(), 2, "pages 0 and 2 rebuilt");
        assert_eq!(index.logical_resident_bytes(), 128);
        assert_eq!(index.resident_bytes(), 2 * disk_unit());

        let runtime = WorkerRuntime::new_with_l1(
            WholeBlockStore::open(root.join("whole")).unwrap(),
            Some(paged),
            index,
            Arc::new(InFlightLoads::new()),
            Arc::clone(&backend) as Arc<dyn BackendStore>,
            1024,
            0,
            0,
            0,
            metrics,
        )
        .with_version_ttl(Duration::ZERO);

        // Both previously-cached pages serve without new backend traffic.
        assert_eq!(
            runtime.serve_range(&req(&object, 0, 8)).await.unwrap(),
            expected(0, 8)
        );
        assert_eq!(
            runtime.serve_range(&req(&object, 128, 8)).await.unwrap(),
            expected(128, 8)
        );
        assert_eq!(backend.ranges().len(), fetches_before, "served from disk");
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn an_index_hit_with_a_deleted_page_file_refetches_instead_of_failing() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        runtime.serve_range(&req(&object, 0, 8)).await.unwrap();

        // Simulate an out-of-band deletion of the page file while the index
        // still believes the page is resident.
        let mut removed = 0;
        for shard in std::fs::read_dir(root.join("paged")).unwrap().flatten() {
            if !shard.file_type().unwrap().is_dir() {
                continue;
            }
            for dir in std::fs::read_dir(shard.path()).unwrap().flatten() {
                let page = dir.path().join("0.page");
                if page.exists() {
                    std::fs::remove_file(&page).unwrap();
                    removed += 1;
                }
            }
        }
        assert_eq!(removed, 1, "found the page file to delete");

        // The read recovers by re-fetching rather than surfacing an error.
        let got = runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
        assert_eq!(got, expected(0, 8));
        assert_eq!(backend.ranges().len(), 2);
        std::fs::remove_dir_all(root).ok();
    }

    /// Build a paged runtime that also has an inclusive L1.
    fn paged_runtime_l1<B: BackendStore + 'static>(
        backend: Arc<B>,
        root: &Path,
        block_size: u32,
        page_size: u32,
        l1_capacity: u64,
        metrics: WorkerMetrics,
    ) -> WorkerRuntime {
        WorkerRuntime::new_with_l1(
            WholeBlockStore::open(root.join("whole")).unwrap(),
            Some(PagedBlockStore::open(root.join("paged"), page_size).unwrap()),
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
            backend,
            block_size,
            0,
            l1_capacity,
            u64::from(page_size),
            metrics,
        )
        .with_version_ttl(Duration::ZERO)
    }

    /// L1 is inclusive and only the byte path admits pages into it. Taking the
    /// zero-copy path for a page that is *not* yet in L1 would silently stop L1
    /// from ever being populated, so the fast path must decline until the pages
    /// are L1-resident — and must still return correct bytes throughout.
    #[tokio::test]
    async fn with_l1_enabled_zero_copy_waits_until_the_pages_are_l1_resident() {
        let root = tmp_root();
        // 4 MiB blocks of 256 KiB pages.
        let page = 256u32 << 10;
        let backend = Arc::new(PagedRampBackend::new(8 << 20));
        let metrics = WorkerMetrics::new(1 << 20);
        let runtime = paged_runtime_l1(
            Arc::clone(&backend),
            &root,
            4 << 20,
            page,
            8 << 20,
            metrics.clone(),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        // Straddles the page-0/page-1 boundary.
        let offset = u64::from(page) - 1024;
        let len = u64::from(page) + 4096;
        let request = req(&object, offset, len);

        // First read: origin miss, bytes, and it admits the pages into L1.
        assert!(matches!(
            runtime.serve(&request).await.unwrap(),
            ServeOutcome::Bytes(_)
        ));
        assert!(runtime.l1_page_count() > 0, "byte path must populate L1");

        // Now that every covered page is L1-resident, zero-copy is safe and
        // must produce byte-identical output.
        let outcome = runtime.serve(&request).await.unwrap();
        assert!(
            matches!(outcome, ServeOutcome::SendfileMany(_)),
            "L1-resident cross-page read must go zero-copy"
        );
        assert_eq!(read_handle(outcome), expected(offset, len));
        std::fs::remove_dir_all(root).ok();
    }

    /// A span that is *partially* L1-resident — some pages in DRAM, the rest
    /// only on disk — is the state a real worker reaches constantly, since L1
    /// is much smaller than L2 and evicts under pressure while L2 keeps every
    /// page.
    ///
    /// Zero-copy must decline here. L1 is inclusive and only the byte path
    /// admits pages into it; serving the whole span with `sendfile` would leave
    /// the missing pages permanently absent from L1, so a hot range that lost
    /// one page could never be fully re-promoted. The byte path re-admits it,
    /// and the *next* read of the span goes zero-copy.
    #[tokio::test]
    async fn a_partially_l1_resident_span_falls_back_and_re_admits_the_missing_page() {
        let root = tmp_root();
        let page = 256u32 << 10;
        let backend = Arc::new(PagedRampBackend::new(8 << 20));
        let runtime = paged_runtime_l1(
            Arc::clone(&backend),
            &root,
            4 << 20,
            page,
            8 << 20,
            WorkerMetrics::new(1 << 20),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        // Spans pages 0..=2 and clears the size threshold.
        let offset = u64::from(page) - 1024;
        let len = u64::from(page) + 4096;
        let request = req(&object, offset, len);

        // Warm: byte path admits every covered page into L1 and L2.
        let _ = runtime.serve(&request).await.unwrap();
        let block = runtime.block_for(&object, offset, &Version::new("v1"));

        // Evict exactly one covered page from L1. L2 still has all three.
        assert!(
            runtime.l1_drop_page_for_test(&block, PageIndex(1)),
            "page 1 must have been L1-resident to evict it"
        );

        // Partial residency: must fall back to the byte path, byte-exact.
        let outcome = runtime.serve(&request).await.unwrap();
        let bytes = match outcome {
            ServeOutcome::Bytes(b) => b,
            ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => panic!(
                "a partially L1-resident span must not go zero-copy: it would \
                 leave the missing page out of L1 forever"
            ),
        };
        assert_eq!(bytes, expected(offset, len));

        // The fallback re-admitted the missing page, so the span is whole again
        // and the next read is zero-copy.
        let outcome = runtime.serve(&request).await.unwrap();
        assert!(
            matches!(outcome, ServeOutcome::SendfileMany(_)),
            "once every page is back in L1 the read must go zero-copy again"
        );
        assert_eq!(read_handle(outcome), expected(offset, len));

        std::fs::remove_dir_all(root).ok();
    }

    /// Size must not disqualify a read from zero-copy. A per-request latency
    /// benchmark makes small L1-resident reads look better on the byte path,
    /// but that inverts under load — the copy competes for memory bandwidth,
    /// so the byte path plateaus while sendfile keeps scaling. A tiny read
    /// straddling a page boundary must still be served zero-copy.
    #[tokio::test]
    async fn even_a_tiny_l1_resident_cross_page_read_goes_zero_copy() {
        let root = tmp_root();
        let page = 256u32 << 10;
        let backend = Arc::new(PagedRampBackend::new(8 << 20));
        let runtime = paged_runtime_l1(
            Arc::clone(&backend),
            &root,
            4 << 20,
            page,
            8 << 20,
            WorkerMetrics::new(1 << 20),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        // 4 KiB straddling the page-0/page-1 boundary: the smallest realistic
        // cross-page read, and the case a size threshold would have excluded.
        let offset = u64::from(page) - 2048;
        let len = 4096;
        let request = req(&object, offset, len);

        // Warm L1 so residency is not what decides the path.
        let _ = runtime.serve(&request).await.unwrap();
        assert!(runtime.l1_page_count() > 0, "byte path must populate L1");

        let outcome = runtime.serve(&request).await.unwrap();
        assert!(
            matches!(outcome, ServeOutcome::SendfileMany(_)),
            "a small L1-resident cross-page read must still go zero-copy"
        );
        assert_eq!(read_handle(outcome), expected(offset, len));
        std::fs::remove_dir_all(root).ok();
    }

    /// A read spanning several pages must come back as one `sendfile` segment
    /// per page — never as stitched bytes — and the concatenation of those
    /// segments must equal the requested range exactly.
    #[tokio::test]
    async fn paged_mode_serves_a_cross_page_read_via_multi_sendfile() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        // 200 bytes from offset 100 spans pages 1..=4 at a 64-byte page size.
        let request = req(&object, 100, 200);

        // Warm every covered page.
        assert_eq!(
            runtime.serve_range(&request).await.unwrap(),
            expected(100, 200)
        );

        match runtime.serve(&request).await.unwrap() {
            ServeOutcome::SendfileMany(handles) => {
                assert_eq!(handles.len(), 4, "one handle per covered page");
                let total: u64 = handles.iter().map(|h| h.len).sum();
                assert_eq!(total, 200, "segments must cover the request exactly");
                assert_eq!(
                    read_handle(ServeOutcome::SendfileMany(handles)),
                    expected(100, 200)
                );
            }
            ServeOutcome::Sendfile(_) => panic!("a 4-page span must not be one handle"),
            ServeOutcome::Bytes(_) => panic!("a resident cross-page read must be zero-copy"),
        }
        std::fs::remove_dir_all(root).ok();
    }

    /// A range whose ends land mid-page must be clipped at both ends, not
    /// rounded out to whole pages.
    #[tokio::test]
    async fn cross_page_sendfile_clips_partial_pages_at_both_ends() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        // Starts 30 into page 0 and ends 10 into page 2.
        let request = req(&object, 30, 108);
        assert_eq!(
            runtime.serve_range(&request).await.unwrap(),
            expected(30, 108)
        );

        let outcome = runtime.serve(&request).await.unwrap();
        assert!(
            matches!(outcome, ServeOutcome::SendfileMany(_)),
            "resident cross-page read must be zero-copy"
        );
        assert_eq!(read_handle(outcome), expected(30, 108));
        std::fs::remove_dir_all(root).ok();
    }

    /// If any covered page is missing, the fast path must decline and let the
    /// byte path re-fetch, rather than serving a short or torn range.
    #[tokio::test]
    async fn cross_page_sendfile_declines_when_a_covered_page_is_absent() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        let request = req(&object, 100, 200);
        assert_eq!(
            runtime.serve_range(&request).await.unwrap(),
            expected(100, 200)
        );

        // Evict one interior page file behind the index's back.
        let mut removed = 0;
        for shard in std::fs::read_dir(root.join("paged")).unwrap().flatten() {
            if !shard.file_type().unwrap().is_dir() {
                continue;
            }
            for dir in std::fs::read_dir(shard.path()).unwrap().flatten() {
                let page = dir.path().join("2.page");
                if page.exists() {
                    std::fs::remove_file(&page).unwrap();
                    removed += 1;
                }
            }
        }
        assert_eq!(removed, 1, "found the interior page to delete");

        // Must still return correct bytes, by falling back and re-fetching.
        assert_eq!(
            runtime.serve_range(&request).await.unwrap(),
            expected(100, 200)
        );
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn paged_mode_serves_a_within_page_read_via_sendfile() {
        let root = tmp_root();
        let backend = Arc::new(PagedRampBackend::new(4096));
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        let request = req(&object, 70, 10);

        // First read is a miss and comes back as bytes.
        assert!(matches!(
            runtime.serve(&request).await.unwrap(),
            ServeOutcome::Bytes(_)
        ));
        // Once resident, the same within-page read is served zero-copy.
        match runtime.serve(&request).await.unwrap() {
            ServeOutcome::Sendfile(handle) => {
                let mut buf = vec![0u8; handle.len as usize];
                // Dup: the descriptor is shared, so this reader must not close it.
                let file = std::fs::File::from(handle.fd.try_clone().unwrap());
                file.read_exact_at(&mut buf, handle.offset).unwrap();
                assert_eq!(Bytes::from(buf), expected(70, 10));
            }
            ServeOutcome::SendfileMany(_) => {
                panic!("a within-page read must be a single sendfile handle")
            }
            ServeOutcome::Bytes(_) => panic!("expected a sendfile handle for a resident page"),
        }
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn overwriting_an_object_reclaims_the_old_versions_pages() {
        let root = tmp_root();
        let backend = Arc::new(VersionedBackend {
            version: std::sync::Mutex::new("v1".into()),
            body: std::sync::Mutex::new(Bytes::from_static(b"aaaaaaaa")),
            fetches: AtomicUsize::new(0),
        });
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");

        runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
        assert_eq!(runtime.block_count(), 1);

        // The source is overwritten: a new etag yields a new BlockId.
        *backend.version.lock().unwrap() = "v2".into();
        *backend.body.lock().unwrap() = Bytes::from_static(b"bbbbbbbb");
        let got = runtime.serve_range(&req(&object, 0, 8)).await.unwrap();

        assert_eq!(got, Bytes::from_static(b"bbbbbbbb"));
        // The superseded version's pages were reclaimed, not left resident.
        assert_eq!(runtime.block_count(), 1, "old version dropped");
        assert_eq!(runtime.logical_resident_bytes(), 8);
        std::fs::remove_dir_all(root).ok();
    }

    #[tokio::test]
    async fn a_paged_read_after_write_hits_the_whole_block_the_write_committed() {
        let root = tmp_root();
        let backend = Arc::new(MutableBackend {
            body: std::sync::Mutex::new(None),
            version: std::sync::Mutex::new("v1".into()),
            fetches: AtomicUsize::new(0),
            puts: AtomicUsize::new(0),
            deletes: AtomicUsize::new(0),
        });
        let runtime = paged_runtime(
            Arc::clone(&backend),
            &root,
            1024,
            64,
            0,
            WorkerMetrics::new(1024),
        );
        let object = ObjectId::new(Backend::Azure, "bucket", "obj");
        let body = Bytes::from((0..200u32).map(|i| (i % 251) as u8).collect::<Vec<u8>>());

        runtime.write_object(&object, body.clone()).await.unwrap();
        let fetches_before = backend.fetches.load(Ordering::SeqCst);

        // The write committed a whole block; a paged read must serve from it
        // rather than going back to the origin.
        let got = runtime.serve_range(&req(&object, 70, 10)).await.unwrap();

        assert_eq!(got, body.slice(70..80));
        assert_eq!(
            backend.fetches.load(Ordering::SeqCst),
            fetches_before,
            "read-after-write must hit"
        );
        std::fs::remove_dir_all(root).ok();
    }
}
