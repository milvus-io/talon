//! Instrumented worker cache request runtime.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

mod background;
mod cache_routing;
mod io;
mod load;
mod namespaces;
pub use namespaces::Worker;
mod origin_head;
pub use background::WorkerBackground;
use background::{async_eviction, page_maintenance};
#[cfg(test)]
mod page_tti_tests;
#[cfg(test)]
mod small_tests;
use crate::admission::rate_limit::NamespaceRateLimiter;
use crate::fs::page_access_shard::{self, Address};
use crate::index::access::PagedAccessRecovery;
use crate::page_access_store::{AccessRecovery, PageAccessStore};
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
use crate::meta::clock::AccessClock;
use crate::small_store::{IdleRecencyCursor, OwnershipLimit, SmallObjectStore};
use crate::store::paged_store::lifecycle::{PageLifecycle, ScanCursor};

use futures::stream::FuturesUnordered;
use futures::StreamExt;
use talon_core::{
    Backend, BackendStore, BlockForm, BlockHandle, BlockId, BlockMeta, Error, ObjectId, ObjectStat,
    ObjectStore, PageIndex, Version, UNCHECKED_VERSION,
};
use talon_transport::data::{CachedBlockPutRequest, CachedRangeRequest, RangeRequest};
use talon_transport::frame::{HEADER_LEN, MAX_PAYLOAD_LEN};
use talon_transport::{codec, ControlMessage, ObjectEntry, MAX_CONTROL_PAYLOAD_LEN};

use crate::store::data_error::{origin_result, CacheMiss};
use crate::{index::access::BlockShape, store::catalog::DiskId, worker_metrics::WorkerMetrics};
use crate::{
    miss::touched_pages, BlockIndex, CacheUnit, InFlightLoads, LoadKey, Lru, MemoryInsert,
    MemoryStore, PagedBlockStore, WholeBlockStore,
};

/// Default lifetime of a cached resolved object version.
///
/// A short TTL keeps warm cache hits from paying a backend `HEAD` per read
/// while still bounding how long a source overwrite can go unnoticed on the
/// read path; the conditional GET (`If-Match`) is the hard correctness guard
/// that catches an overwrite inside the window (issue #163).
const DEFAULT_VERSION_TTL: Duration = Duration::from_secs(3);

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
    page_cleanup: Arc<tokio::sync::Mutex<crate::store::paged_store::cleanup::CleanupCursor>>,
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
                crate::store::paged_store::cleanup::CleanupCursor::new(cleanup_root),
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

    pub(super) fn subscribe_membership_changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.membership_changed.subscribe()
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

    /// Configure page idle collection and restore persisted ages before serving traffic.
    pub fn with_page_gc(self, config: PageGcConfig) -> anyhow::Result<Self> {
        self.with_recovered_page_gc(config, None)
    }

    fn with_recovered_page_gc(
        mut self,
        config: PageGcConfig,
        recovered_pages: Option<PagedAccessRecovery>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.interval_ms > 0
                && config.checkpoint_interval_ms > 0
                && config.scan_batch_size > 0
                && config.delete_batch_size > 0
                && config.io_concurrency > 0,
            "invalid page GC budget"
        );
        anyhow::ensure!(
            config.io_concurrency <= tokio::sync::Semaphore::MAX_PERMITS,
            "page GC concurrency exceeds semaphore capacity"
        );
        for millis in [
            config.tti_ms,
            config.interval_ms,
            config.checkpoint_interval_ms,
        ] {
            anyhow::ensure!(
                Instant::now()
                    .checked_add(Duration::from_millis(millis))
                    .is_some(),
                "page GC duration overflows clock"
            );
        }
        let effective_tti = self
            .dynamic_settings
            .load()
            .as_ref()
            .and_then(|c| {
                c.settings_for(self.namespace.effective_name())
                    .page_tti_hours
            })
            .map(|hours| hours * 3_600_000)
            .unwrap_or(config.tti_ms);
        talon_core::config::validate_page_tti(
            effective_tti,
            self.paged.is_some() || self.small.is_some(),
            config.checkpoint_interval_ms,
        )?;
        if let Some(small) = self.small.as_ref() {
            small.enable_access_tracking()?;
        }
        if let Some(paged) = self.paged.as_ref() {
            self.restore_paged_access(paged, recovered_pages);
        }
        self.page_gc_metrics
            .tti_seconds
            .set(effective_tti as f64 / 1000.0);
        self.page_gc_metrics
            .checkpoint_interval
            .set(config.checkpoint_interval_ms as f64 / 1000.0);
        self.fallback_background_io = Arc::new(tokio::sync::Semaphore::new(config.io_concurrency));
        self.page_gc_config = config;
        Ok(self)
    }

    fn restore_paged_access(
        &self,
        paged: &PagedBlockStore,
        recovered_pages: Option<PagedAccessRecovery>,
    ) {
        // Checkpoints also provide ages for enabling TTI through live settings.
        self.page_lifecycle.enable_access_tracking();
        let now = self.page_clock.now();
        let slots = if recovered_pages.is_some() {
            std::array::from_fn(|_| Vec::new())
        } else {
            self.page_lifecycle.recovery_slots()
        };
        for (shard, slots) in slots.into_iter().enumerate() {
            let dir = paged.root().join(format!("{shard:02x}"));
            let mut recovered_shard = page_access_shard::load(&dir, shard, paged.page_size(), now);
            if let Some(recovered) = &recovered_shard {
                self.page_lifecycle
                    .checkpoint_work()
                    .set_checkpoint_journal(shard, recovered.journal);
            }
            let catalog = recovered_pages.as_ref().map(|pages| &pages[shard]);
            if recovered_shard.is_some()
                || !slots.is_empty()
                || catalog.is_some_and(|blocks| !blocks.is_empty())
            {
                self.page_lifecycle
                    .checkpoint_work()
                    .checkpoint_recovered(shard);
            }
            if let Some(blocks) = catalog {
                let resident: u64 = blocks.values().map(|block| block.pages).sum();
                let mut known = 0;
                let mut future = 0;
                if let Some(recovered) = recovered_shard {
                    if recovered.corrupt {
                        self.page_gc_metrics.corrupt.add(resident);
                    }
                    for (address, access) in recovered.records {
                        let Address::Catalog(disk_id) = address else {
                            continue;
                        };
                        let Some(block) = blocks.get(&disk_id) else {
                            continue;
                        };
                        future += access.future as u64;
                        if !access.records.is_empty() {
                            known += self
                                .page_lifecycle
                                .restore_catalog_ages(block.slot, &access.records);
                        }
                    }
                }
                self.page_gc_metrics.future.add(future);
                self.page_gc_metrics.missing.add(resident - known);
                continue;
            }
            for slot in slots {
                let Some((address, state)) = self.page_lifecycle.recovery_entry(slot) else {
                    continue;
                };
                let recovered = match &mut recovered_shard {
                    Some(shard) => {
                        shard
                            .records
                            .remove(&address)
                            .unwrap_or_else(|| AccessRecovery {
                                corrupt: shard.corrupt,
                                ..Default::default()
                            })
                    }
                    None if paged.journaled() => Default::default(),
                    None => {
                        let id = state.id.materialize();
                        PageAccessStore::load(&paged.dir_for(&id), &id, paged.page_size(), now)
                    }
                };
                let (resident, missing) = state.restore_ages(&recovered.records);
                if recovered.corrupt {
                    self.page_gc_metrics.corrupt.add(resident);
                }
                self.page_gc_metrics.future.add(recovered.future as u64);
                self.page_gc_metrics.missing.add(missing);
            }
        }
        self.refresh_checkpoint_metrics();
    }

    fn refresh_checkpoint_metrics(&self) {
        let (remaining, since) = self.page_lifecycle.checkpoint_work().dirty_summary();
        let oldest = since.map_or(0, |since| self.page_clock.now().saturating_sub(since));
        self.page_gc_metrics.dirty_blocks.set(remaining as f64);
        self.page_gc_metrics.dirty_age.set(oldest as f64 / 1000.0);
        let (deletions, rebuilds) = self.page_lifecycle.checkpoint_work().checkpoint_backlog();
        self.page_gc_metrics.pending_deletions.set(deletions as f64);
        self.page_gc_metrics
            .pending_rebuild_shards
            .set(rebuilds as f64);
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

    pub(super) async fn seal_small_for_shutdown(&self) {
        if let Some(small) = &self.small {
            // Seals make payloads replayable. WAL rotation and compaction
            // can wait until the next run without losing those writes.
            if let Err(error) = small
                .seal_for_shutdown(self.background_budget.clone())
                .await
            {
                tracing::warn!(%error, "small object shutdown seal failed");
            }
        }
    }

    pub(super) async fn checkpoint_small_access_on_shutdown(&self, deadline: tokio::time::Instant) {
        if let Some(small) = &self.small {
            if let Err(error) = small
                .checkpoint_access_on_shutdown(self.background_budget.clone(), deadline)
                .await
            {
                if error.kind() != std::io::ErrorKind::Interrupted {
                    tracing::warn!(%error, "small object shutdown access flush failed");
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

    /// Record an L2 hit. The preceding index lookup already marks recency.
    fn record_l2_hit(&self) {
        self.metrics.record_l2_hit();
        talon_telemetry::cache_tier("l2");
        self.metrics.record_cache_hit();
    }

    fn refresh_l1_metrics(&self) {
        let (pages, bytes) = self
            .registry()
            .map(|r| r.l1_budget.residency())
            .unwrap_or_else(|| (self.l1.len() as u64, self.l1.resident_bytes()));
        self.metrics.update_l1_residency(pages, bytes);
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
mod tests;
