//! Cache namespaces own their cache state; placement continues to hash BlockId.
use super::*;
use crate::cache_reset::incompatible;
use crate::fs::fd_cache::FdCache;
use crate::page_access_store::CacheRootLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{collections::BTreeMap, path::Path, sync::RwLock};
use talon_core::{NamespaceId, WorkerConfig, DEFAULT_NAMESPACE};

/// Bounds all namespace and credential-scope cache runtimes and disk directories.
const MAX_CACHE_RUNTIMES: usize = 4096;

/// Cache identity is separate from the original namespace used by policy and QoS.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct CacheIdentity(String);
impl CacheIdentity {
    pub(super) fn new(
        namespace: &NamespaceId,
        scope: Option<talon_core::backend::AccessScope>,
    ) -> Self {
        // Namespace names cannot contain '/', making the compound identity
        // unambiguous while static lookups can still borrow the original name.
        Self(match scope {
            Some(scope) => format!("{}/{}", namespace.effective_name(), scope.as_str()),
            None => namespace.effective_name().to_owned(),
        })
    }
}
impl std::borrow::Borrow<str> for CacheIdentity {
    fn borrow(&self) -> &str {
        &self.0
    }
}

pub(super) struct NamespaceRuntimes {
    dynamic_settings: Arc<arc_swap::ArcSwapOption<talon_core::dynamic_config::WorkerDynamicConfig>>,
    uring: bool,
    membership: Arc<Mutex<Option<Arc<MembershipSnapshot>>>>,
    membership_changed: tokio::sync::watch::Sender<()>,
    checkpoints_stopped: AtomicBool,
    workers: RwLock<BTreeMap<CacheIdentity, Arc<WorkerRuntime>>>,
    initialize: tokio::sync::Mutex<()>,
    initializers: Arc<Mutations>,
    config: WorkerConfig,
    root_lock: Arc<CacheRootLock>,
    // Both cache adapters receive the same service and canonical cache root.
    journal_service: Arc<talon_journal::JournalService>,
    catalog_admission: Arc<tokio::sync::Semaphore>,
    backend: Arc<dyn BackendStore>,
    background_heads: Option<Arc<origin_head::OriginHeads>>,
    metrics: WorkerMetrics,
    limiter: Arc<NamespaceRateLimiter>,
    load_slots: Arc<tokio::sync::Semaphore>,
    load_bytes: Arc<tokio::sync::Semaphore>,
    pub(super) l1_budget: Arc<crate::memory_store::L1Budget>,
    whole_fds: Arc<FdCache>,
    page_fds: Arc<FdCache>,
    background_budget: Arc<crate::background::BackgroundBudget>,
}

impl NamespaceRuntimes {
    pub(super) fn validate_settings(
        &self,
        config: &talon_core::dynamic_config::WorkerDynamicConfig,
    ) -> Result<(), String> {
        let validate = |overrides: &talon_core::NamespaceCacheConfig, hours| {
            self.config
                .validate_namespace_tti(overrides, hours)
                .map_err(|e| e.to_string())
        };
        let defaults = talon_core::NamespaceCacheConfig::default();
        if let Some(hours) = config.page_tti_hours {
            validate(&defaults, hours)?;
        }
        for rule in &config.namespace_rules {
            if let Some(hours) = rule.config.page_tti_hours {
                validate(&defaults, hours)?;
            }
        }
        let workers = self.workers.read().unwrap();
        let names: std::collections::BTreeSet<_> = config
            .namespaces
            .keys()
            .chain(self.config.namespaces.keys())
            .map(String::as_str)
            .chain(
                workers
                    .values()
                    .map(|worker| worker.namespace.effective_name()),
            )
            .collect();
        for name in names {
            if let Some(hours) = config.settings_for(name).page_tti_hours {
                validate(self.config.namespaces.get(name).unwrap_or(&defaults), hours)?;
            }
        }
        Ok(())
    }
    pub(super) fn publish_settings(&self, config: talon_core::dynamic_config::WorkerDynamicConfig) {
        // Keep runtime insertion and its initial gauge refresh outside this update.
        let workers = self.workers.read().unwrap();
        self.background_budget.update(&config);
        self.dynamic_settings.store(Some(Arc::new(config)));
        for runtime in workers.values() {
            runtime.refresh_tti_gauge();
        }
    }
    pub(super) fn snapshot(&self) -> Vec<Arc<WorkerRuntime>> {
        self.workers.read().unwrap().values().cloned().collect()
    }

    fn open(
        self: &Arc<Self>,
        namespace: &NamespaceId,
        scope: Option<talon_core::backend::AccessScope>,
        backend: Option<Arc<dyn BackendStore>>,
    ) -> anyhow::Result<WorkerRuntime> {
        let config = &self.config;
        let cache = config.namespace_cache_config(namespace)?;
        let namespace_root = self.journal_service.root().join(namespace.effective_name());
        checked_dir(&namespace_root)?;
        let root = match &scope {
            None => namespace_root.join("shared"),
            Some(scope) => {
                let scopes = namespace_root.join("scopes");
                checked_dir(&scopes)?;
                scopes.join(scope.as_str())
            }
        };
        checked_dir(&root)?;
        // Persist geometry independently for each namespace. A changed page size
        // must never reinterpret existing page indices on restart.
        let identity_path = root.join("cache_geometry.json");
        let geometry = (config.block_size, cache.l2_page_size_bytes);
        match std::fs::read(&identity_path) {
            Ok(bytes) => {
                let stored = serde_json::from_slice::<(u32, u64)>(&bytes).map_err(|error| {
                    incompatible(format!(
                        "invalid cache geometry at {}: {error}",
                        identity_path.display()
                    ))
                })?;
                anyhow::ensure!(stored == geometry, incompatible(format!(
                    "cache geometry changed for namespace {}; use a new empty namespace cache directory",
                    namespace.effective_name()
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                use std::io::Write;
                let temp = root.join(".cache_geometry.tmp");
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .open(&temp)?;
                file.write_all(&serde_json::to_vec(&geometry)?)?;
                file.sync_all()?;
                std::fs::rename(temp, &identity_path)?;
                std::fs::File::open(&root)?.sync_all()?;
            }
            Err(error) => return Err(error.into()),
        }
        let small = cache_routing::open_small_store(
            &root,
            crate::small_store::SmallStoreOptions {
                threshold: config.small_object_threshold_bytes,
                segment_size: config.small_object_segment_bytes,
                capacity: config.capacity_bytes,
                compact: true,
            },
            Some(self.root_lock.clone()),
            Some(&self.journal_service),
            Some(self.background_budget.clone()),
        )?;
        let catalog = crate::store::catalog::Catalog::open_deferred(
            &self.journal_service,
            &root,
            self.catalog_admission.clone(),
            Some(self.background_budget.clone()),
        )?;
        let store =
            WholeBlockStore::open_with_catalog(&root, self.whole_fds.clone(), catalog.clone())?;
        let store = store.with_uring(self.uring)?;
        let paged = if cache.l2_page_size_bytes > 0 {
            let path = catalog.store_path(&root.join("paged"))?;
            let registered = catalog.registered(&path, cache.l2_page_size_bytes as u32)?;
            if !registered {
                anyhow::ensure!(
                    !root.join("paged").try_exists()?,
                    incompatible("paged cache has no journal; use a new empty cache directory (legacy migration is not supported)")
                );
                catalog.register(&path, cache.l2_page_size_bytes as u32)?;
            }
            checked_dir(&root.join("paged"))?;
            Some(
                PagedBlockStore::open_with_fd_cache(
                    root.join("paged"),
                    cache.l2_page_size_bytes as u32,
                    self.page_fds.clone(),
                )?
                .with_catalog(catalog.clone(), path)
                .with_root_lock(self.root_lock.clone())
                .with_uring(self.uring)?,
            )
        } else {
            None
        };
        let recovery_started = Instant::now();
        let (index, recovered_pages) = catalog.startup_index(cache.l2_page_size_bytes as u32)?;
        tracing::info!(root = %root.display(), blocks = index.len(),
            elapsed_ms = recovery_started.elapsed().as_millis() as u64,
            "cache index restored");
        let runtime_started = Instant::now();
        let mut worker = WorkerRuntime::new_with_l1_policy(
            store,
            paged,
            small,
            RuntimeIndex::RecoveredCatalog(index),
            Arc::new(InFlightLoads::new()),
            self.backend.clone(),
            config.block_size,
            config.capacity_bytes,
            config.l1_capacity_bytes,
            cache.l1_page_size_bytes,
            self.metrics.clone(),
            true,
        )
        .with_backend_kind(config.resolved_backend()?)
        .with_rate_limiter(self.limiter.clone())
        .with_paged_miss_run_concurrency(cache.paged_miss_run_concurrency);
        if config.ownership_gc_enabled {
            if let Some(small) = &worker.small {
                small.init_ownership();
            }
        }
        worker.namespace = namespace.normalized();
        worker.dynamic_settings = self.dynamic_settings.clone();
        worker.page_mutations = Arc::new(Mutations::new(self.uring));
        worker.background_heads = self.background_heads.clone();
        // The backend is deliberately absent for recovered credential scopes.
        worker.backend = Arc::new(backend.map(OnceLock::from).unwrap_or_default());
        worker.page_gc_metrics = PageGcMetrics::with_scope(
            &self.metrics.registry,
            namespace.effective_name(),
            scope.as_ref().map(|scope| scope.as_str()),
        );
        worker.l1 = Arc::new(MemoryStore::with_shared_budget(
            config.l1_capacity_bytes,
            cache.l1_page_size_bytes,
            self.l1_budget.clone(),
        ));
        let page_gc_started = Instant::now();
        let page_gc = PageGcConfig::from_settings(
            config,
            cache.page_tti_hours,
            cache.page_access_checkpoint_interval_minutes,
            cache.page_gc_interval_minutes,
        );
        worker = worker.with_recovered_page_gc(page_gc, Some(recovered_pages))?;
        tracing::info!(root = %root.display(),
            page_gc_ms = page_gc_started.elapsed().as_secs_f64() * 1000.0,
            "cache runtime page recovery phases");
        tracing::info!(root = %root.display(),
            elapsed_ms = runtime_started.elapsed().as_millis() as u64,
            "cache runtime restored");
        worker.membership = self.membership.clone();
        worker.membership_changed = self.membership_changed.clone();
        worker.cache_identity = CacheIdentity::new(namespace, scope);
        worker.namespace_parent = Arc::downgrade(self);
        worker.load_slots = self.load_slots.clone();
        worker.load_bytes = self.load_bytes.clone();
        worker.load_inflight_bytes = config.load_inflight_bytes;
        worker.background_budget = Some(self.background_budget.clone());
        Ok(worker)
    }

    async fn resolve(
        self: &Arc<Self>,
        namespace: &NamespaceId,
        scope: Option<talon_core::backend::AccessScope>,
        backend: Arc<dyn BackendStore>,
    ) -> anyhow::Result<Arc<WorkerRuntime>> {
        namespace.validate()?;
        let identity = CacheIdentity::new(namespace, scope.clone());
        if let Some(worker) = self.workers.read().unwrap().get(&identity) {
            if worker.backend.get().is_none() {
                let _ = worker.backend.set(backend);
            }
            return Ok(worker.clone());
        }
        // The initializer owns publication even when the triggering request is
        // cancelled. Holding this mutex in a detached task prevents duplicate
        // runtimes and competing writes to the same namespace.
        let registry = self.clone();
        let namespace = namespace.normalized();
        self.initializers
            .run(async move {
                let _guard = registry.initialize.lock().await;
                if let Some(worker) = registry.workers.read().unwrap().get(&identity) {
                    let _ = worker.backend.set(backend);
                    return Ok(worker.clone());
                }
                anyhow::ensure!(
                    registry.workers.read().unwrap().len() < MAX_CACHE_RUNTIMES,
                    "cache runtime limit reached"
                );
                let owner = registry.clone();
                let worker = Arc::new(
                    tokio::task::spawn_blocking(move || {
                        owner.open(&namespace, scope, Some(backend))
                    })
                    .await??,
                );
                // Publish after index recovery; background cleanup also covers
                // newly discovered namespaces without delaying their first read.
                {
                    let mut workers = registry.workers.write().unwrap();
                    worker.refresh_tti_gauge();
                    if registry.checkpoints_stopped.load(Ordering::Acquire) {
                        worker.stop_storage_checkpoints();
                    } else {
                        worker.start_storage_checkpoints();
                    }
                    workers.insert(identity, worker.clone());
                }
                registry.membership_changed.send_replace(());
                Ok::<_, anyhow::Error>(worker)
            })
            .await
    }
}

fn checked_dir(path: &Path) -> anyhow::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => anyhow::ensure!(
            meta.is_dir() && !meta.file_type().is_symlink(),
            incompatible(format!(
                "namespace cache path must be a real directory: {}",
                path.display()
            ))
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir(path)?;
            std::fs::File::open(
                path.parent()
                    .ok_or_else(|| anyhow::anyhow!("cache directory has no parent"))?,
            )?
            .sync_all()?;
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn existing_directory(path: &Path) -> std::io::Result<bool> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(metadata.is_dir()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

impl WorkerRuntime {
    fn start_storage_checkpoints(&self) {
        // Small-store checkpoints already start during recovery.
        self.store.start_catalog_checkpoints();
    }

    fn stop_storage_checkpoints(&self) {
        self.store.stop_catalog_checkpoints();
        if let Some(small) = &self.small {
            small.stop_checkpoints();
        }
    }

    #[cfg(test)]
    pub(crate) async fn checkpoint_catalog(&self) -> anyhow::Result<()> {
        self.store.checkpoint_catalog().await
    }
    pub(crate) fn inflight_count(&self) -> u64 {
        self.inflight.len() as u64
    }
    pub(crate) fn page_count(&self) -> u64 {
        self.index.page_count()
    }

    /// Keep streamed PUT staging in the same namespace directory as cached data.
    pub(crate) fn staging_file(&self) -> std::io::Result<tempfile::NamedTempFile> {
        tempfile::NamedTempFile::new_in(self.store.root())
    }

    /// Effective namespace of this cache runtime.
    pub fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    pub(super) fn registry(&self) -> Option<Arc<NamespaceRuntimes>> {
        self.namespace_parent.upgrade()
    }
}

/// Process-wide namespace routing and cache runtime ownership.
pub struct Worker {
    default_runtime: Arc<WorkerRuntime>,
    registry: Option<Arc<NamespaceRuntimes>>,
}

impl Worker {
    /// Build a worker around a single runtime for tests and local tools.
    pub fn standalone(runtime: Arc<WorkerRuntime>) -> Arc<Self> {
        Arc::new(Self {
            default_runtime: runtime,
            registry: None,
        })
    }

    pub fn default_runtime(&self) -> &Arc<WorkerRuntime> {
        &self.default_runtime
    }

    pub fn update_membership(
        &self,
        view: Option<talon_core::worker_membership::WorkerDiscovery>,
        observed: Instant,
    ) -> anyhow::Result<()> {
        self.default_runtime.publish_membership(view, observed, || {
            self.namespace_runtimes()
                .iter()
                .map(|runtime| {
                    (
                        runtime.cache_identity.clone(),
                        runtime.capture_ownership_limits(),
                    )
                })
                .collect()
        })
    }

    pub(super) fn stop_storage_checkpoints(&self) {
        if let Some(registry) = &self.registry {
            let workers = registry.workers.read().unwrap();
            registry.checkpoints_stopped.store(true, Ordering::Release);
            for worker in workers.values() {
                worker.stop_storage_checkpoints();
            }
        } else {
            self.default_runtime.stop_storage_checkpoints();
        }
    }

    pub(super) async fn drain_namespace_initializers(&self) {
        if let Some(registry) = &self.registry {
            registry.initializers.drain().await;
        }
    }

    pub fn effective_namespace_settings(
        &self,
        namespace: &talon_core::NamespaceId,
        config: Option<&talon_core::dynamic_config::WorkerDynamicConfig>,
    ) -> Result<talon_core::dynamic_config::NamespaceDynamicConfig, String> {
        let startup = &self
            .registry
            .as_ref()
            .ok_or("namespace registry unavailable")?
            .config;
        let cache = startup
            .namespace_cache_config(namespace)
            .map_err(|error| error.to_string())?;
        let tuning = config
            .map(|config| config.settings_for(namespace.effective_name()))
            .unwrap_or_default();
        let dynamic_policy =
            config.map(|config| config.effective_rate_limits(&startup.rate_limits));
        let policy = dynamic_policy.as_ref().unwrap_or(&startup.rate_limits);
        Ok(talon_core::dynamic_config::NamespaceDynamicConfig {
            rate_limits: Some(if policy.enabled {
                policy.limits_for(namespace)
            } else {
                Default::default()
            }),
            page_tti_hours: Some(tuning.page_tti_hours.unwrap_or(cache.page_tti_hours)),
        })
    }

    /// Open configured namespaces and every persisted credential scope under one locked root.
    pub fn open_namespaces(
        config: &WorkerConfig,
        root_lock: Arc<CacheRootLock>,
        backend: Arc<dyn BackendStore>,
        metrics: WorkerMetrics,
    ) -> anyhow::Result<Self> {
        Self::open_namespaces_with_uring(config, root_lock, backend, metrics, false)
    }

    pub fn open_namespaces_with_uring(
        config: &WorkerConfig,
        root_lock: Arc<CacheRootLock>,
        backend: Arc<dyn BackendStore>,
        metrics: WorkerMetrics,
        uring: bool,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        let journal_service = crate::store::catalog::service(root_lock.clone())?;
        anyhow::ensure!(
            !journal_service
                .root()
                .join(crate::store::catalog::DIRECTORY)
                .try_exists()?,
            incompatible(
                "root-level cache catalog is unsupported; use a new empty cache directory"
            )
        );
        tracing::info!(
            native = journal_service.is_native(),
            "cache journal runtime opened"
        );
        let background_budget = crate::background::BackgroundBudget::new(config);
        let registry = Arc::new(NamespaceRuntimes {
            uring,
            membership: Arc::new(Mutex::new(None)),
            membership_changed: tokio::sync::watch::channel(()).0,
            checkpoints_stopped: AtomicBool::new(false),
            workers: RwLock::new(BTreeMap::new()),
            initialize: tokio::sync::Mutex::new(()),
            initializers: Arc::new(Mutations::default()),
            config: config.clone(),
            root_lock,
            journal_service,
            catalog_admission: crate::store::catalog::transaction_budget(),
            backend,
            background_heads: uring
                .then(|| origin_head::OriginHeads::new(config.stale_gc_head_concurrency)),
            metrics,
            dynamic_settings: Arc::new(arc_swap::ArcSwapOption::empty()),
            limiter: Arc::new(NamespaceRateLimiter::new(config.rate_limits.clone())),
            load_slots: Arc::new(tokio::sync::Semaphore::new(8)),
            load_bytes: Arc::new(tokio::sync::Semaphore::new(
                config.load_inflight_bytes as usize,
            )),
            l1_budget: Arc::default(),
            whole_fds: Arc::new(FdCache::new(config.whole_fd_cache_capacity)),
            page_fds: Arc::new(FdCache::for_pages(config.page_fd_cache_capacity)),
            background_budget,
        });
        let mut names = std::collections::BTreeSet::from([DEFAULT_NAMESPACE.to_owned()]);
        names.extend(config.namespaces.keys().cloned());
        for entry in std::fs::read_dir(registry.journal_service.root())? {
            let entry = entry?;
            if entry.file_name() == "lost+found" {
                continue;
            }
            if entry.file_type()?.is_dir() || entry.file_type()?.is_symlink() {
                let name = entry
                    .file_name()
                    .into_string()
                    .map_err(|_| incompatible("invalid namespace directory"))?;
                // Never silently strand an old flat cache or adopt it as a namespace.
                let recognized = existing_directory(&entry.path().join("shared"))?
                    || existing_directory(&entry.path().join("scopes"))?
                    || (entry.file_type()?.is_dir()
                        && std::fs::read_dir(entry.path())?
                            .next()
                            .transpose()?
                            .is_none());
                anyhow::ensure!(recognized, incompatible(format!(
                    "legacy/unrecognized cache directory {}; configure a new cache root for namespace storage",
                    entry.path().display()
                )));
                names.insert(name);
            }
        }
        anyhow::ensure!(names.len() <= MAX_CACHE_RUNTIMES, "too many namespaces");
        for name in names {
            let namespace = NamespaceId::named(&name);
            namespace
                .validate()
                .map_err(|error| incompatible(error.to_string()))?;
            let namespace_root = registry.journal_service.root().join(&name);
            checked_dir(&namespace_root)?;
            let has_shared = match std::fs::symlink_metadata(namespace_root.join("shared")) {
                Ok(_) => true,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                Err(error) => return Err(error.into()),
            };
            let scopes = namespace_root.join("scopes");
            let has_scopes = match std::fs::symlink_metadata(&scopes) {
                Ok(_) => true,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                Err(error) => return Err(error.into()),
            };
            if namespace.is_default()
                || config.namespaces.contains_key(&name)
                || has_shared
                || !has_scopes
            {
                anyhow::ensure!(
                    registry.workers.read().unwrap().len() < MAX_CACHE_RUNTIMES,
                    "too many cache runtimes"
                );
                let worker =
                    Arc::new(registry.open(&namespace, None, Some(registry.backend.clone()))?);
                registry
                    .workers
                    .write()
                    .unwrap()
                    .insert(worker.cache_identity.clone(), worker);
            }
            if has_scopes {
                checked_dir(&scopes)?;
                for entry in std::fs::read_dir(scopes)? {
                    let entry = entry?;
                    let scope = entry
                        .file_name()
                        .into_string()
                        .map_err(|_| incompatible("invalid credential scope directory"))?
                        .parse::<talon_core::backend::AccessScope>()
                        .map_err(|error| incompatible(error.to_string()))?;
                    anyhow::ensure!(
                        registry.workers.read().unwrap().len() < MAX_CACHE_RUNTIMES,
                        "too many cache runtimes"
                    );
                    let worker = Arc::new(registry.open(&namespace, Some(scope), None)?);
                    registry
                        .workers
                        .write()
                        .unwrap()
                        .insert(worker.cache_identity.clone(), worker);
                }
            }
        }
        let workers = registry.workers.read().unwrap();
        for worker in workers.values() {
            worker.start_storage_checkpoints();
        }
        let default_runtime = workers[DEFAULT_NAMESPACE].clone();
        drop(workers);
        Ok(Self {
            default_runtime,
            registry: Some(registry),
        })
    }

    /// Resolve an explicit identity, inheriting the global cache policy when absent.
    pub async fn for_namespace(
        &self,
        namespace: &NamespaceId,
    ) -> anyhow::Result<Arc<WorkerRuntime>> {
        namespace.validate()?;
        if let Some(registry) = &self.registry {
            if let Some(worker) = registry
                .workers
                .read()
                .unwrap()
                .get(namespace.effective_name())
            {
                return Ok(worker.clone());
            }
            registry
                .resolve(namespace, None, registry.backend.clone())
                .await
        } else {
            anyhow::ensure!(
                self.default_runtime.serves_namespace(namespace),
                "runtime has no namespace registry"
            );
            Ok(self.default_runtime.clone())
        }
    }

    /// Snapshot every namespace and credential scope for maintenance and process metrics.
    pub fn namespace_runtimes(&self) -> Vec<Arc<WorkerRuntime>> {
        match &self.registry {
            Some(registry) => registry.snapshot(),
            None => vec![self.default_runtime.clone()],
        }
    }

    /// Resolve namespace and credential metadata consistently for every operation.
    pub async fn for_request(
        &self,
        header: &talon_transport::FrameHeader,
        payload: &[u8],
    ) -> Result<Arc<WorkerRuntime>, talon_transport::DataPlaneError> {
        use talon_transport::{data, DataErrorCode, DataPlaneError, MsgType, HEADER_LEN};
        let (namespace, broker) = (|| -> anyhow::Result<_> {
            let (metadata, _) = talon_transport::envelope::decode(header, payload)?;
            let mut frame = Vec::new();
            let legacy = if matches!(
                header.msg_type,
                MsgType::GetRangeNamespace
                    | MsgType::GetCachedRangeNamespace
                    | MsgType::GetVersionedRangeNamespace
                    | MsgType::GetExactRangeNamespace
            ) {
                frame.reserve(HEADER_LEN + payload.len());
                frame.extend_from_slice(&header.encode());
                frame.extend_from_slice(payload);
                Some(match header.msg_type {
                    MsgType::GetExactRangeNamespace => {
                        data::decode_exact_namespace_request(&frame)?.1.namespace
                    }
                    MsgType::GetRangeNamespace => {
                        data::decode_namespace_request(&frame)?.1.namespace
                    }
                    MsgType::GetCachedRangeNamespace => {
                        data::decode_cached_namespace_request(&frame)?.1.namespace
                    }
                    _ => {
                        data::decode_versioned_namespace_request(&frame)?
                            .1
                            .namespace
                    }
                })
            } else {
                None
            };
            if let (Some(a), Some(b)) = (&metadata.namespace, &legacy) {
                anyhow::ensure!(
                    a.effective_name() == b.effective_name(),
                    "conflicting namespace identities"
                );
            }
            let namespace = metadata.namespace.or(legacy).unwrap_or_default();
            namespace.validate()?;
            Ok((namespace, metadata.credential_broker))
        })()
        .map_err(|error| DataPlaneError {
            code: DataErrorCode::InvalidRequest,
            message: error.to_string(),
        })?;
        let registry = self.registry.as_ref();
        // The startup URL only determines whether a default route exists.
        // The resolver reads the active URL when binding credentials.
        let worker_url = registry
            .and_then(|registry| registry.config.credential_endpoint.as_ref())
            .map(|endpoint| endpoint.expose().as_str());
        if let Some(broker) =
            broker.filter(|broker| broker.config().url_with_default(worker_url).is_some())
        {
            let (backend, bucket, objects) =
                request_target(header, payload).map_err(|error| DataPlaneError {
                    code: DataErrorCode::InvalidRequest,
                    message: error.to_string(),
                })?;
            let result = async {
                self.default_runtime.ensure_configured_backend(backend)?;
                let registry = registry
                    .ok_or_else(|| anyhow::anyhow!("runtime has no credential scope registry"))?;
                let resolved = registry
                    .backend
                    .bind_request(backend, &bucket, broker.config())
                    .await?;
                anyhow::ensure!(
                    resolved.scope.is_some(),
                    "explicit credentials require a cache scope"
                );
                for object in &objects {
                    resolved.store.validate_object(object)?;
                }
                registry
                    .resolve(&namespace, resolved.scope, resolved.store)
                    .await
            }
            .await;
            return result.map_err(|error| DataPlaneError {
                code: crate::store::data_error::classify(&error),
                message: error.to_string(),
            });
        }
        self.for_namespace(&namespace)
            .await
            .map_err(|error| DataPlaneError {
                code: DataErrorCode::Internal,
                message: error.to_string(),
            })
    }
}

#[cfg(test)]
impl std::ops::Deref for Worker {
    type Target = WorkerRuntime;

    fn deref(&self) -> &WorkerRuntime {
        &self.default_runtime
    }
}

/// Resolve one request's target before selecting its credential-scoped cache.
/// A batch shares one Broker request, so none of its blocks may cross that target.
fn request_target(
    header: &talon_transport::FrameHeader,
    payload: &[u8],
) -> anyhow::Result<(Backend, String, Vec<ObjectId>)> {
    use talon_transport::{data, MsgType, HEADER_LEN};
    let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
    frame.extend_from_slice(&header.encode());
    frame.extend_from_slice(payload);
    let object = match header.msg_type {
        MsgType::GetRange => data::decode_request(&frame)?.1.object,
        MsgType::GetRangeNamespace => data::decode_namespace_request(&frame)?.1.request.object,
        MsgType::GetExactRange => data::decode_exact_request(&frame)?.1.request.object,
        MsgType::GetExactRangeNamespace => {
            data::decode_exact_namespace_request(&frame)?
                .1
                .request
                .request
                .object
        }
        MsgType::GetVersionedRange => data::decode_versioned_request(&frame)?.1.request.object,
        MsgType::GetVersionedRangeNamespace => {
            data::decode_versioned_namespace_request(&frame)?
                .1
                .request
                .request
                .object
        }
        MsgType::GetCachedRange => data::decode_cached_request(&frame)?.1.object,
        MsgType::GetCachedRangeNamespace => {
            data::decode_cached_namespace_request(&frame)?
                .1
                .request
                .object
        }
        MsgType::Put => data::decode_put_header(&frame)?.1.object,
        MsgType::AdmitCachedBlock => data::decode_cached_block_put_header(&frame)?.1.block.object,
        MsgType::Delete => data::decode_delete(&frame)?.1.object,
        MsgType::Control => match codec::decode_request(&frame)?.1 {
            ControlMessage::StatObject { object } => object,
            ControlMessage::LoadBlock { block, .. } => block.object,
            ControlMessage::BatchLoad { blocks } => {
                let first = blocks
                    .first()
                    .ok_or_else(|| anyhow::anyhow!("empty credential-scoped batch"))?;
                let object = &first.block.object;
                anyhow::ensure!(
                    blocks
                        .iter()
                        .all(|request| request.block.object.backend == object.backend
                            && request.block.object.bucket == object.bucket),
                    "credential-scoped batch must use one backend and bucket"
                );
                return Ok((
                    object.backend,
                    object.bucket.clone(),
                    blocks
                        .into_iter()
                        .map(|request| request.block.object)
                        .collect(),
                ));
            }
            ControlMessage::ListObjects { prefix } => {
                let mut parts = prefix.trim_start_matches('/').splitn(3, '/');
                let backend = parts.next().unwrap_or("").parse()?;
                let bucket = parts.next().unwrap_or("");
                anyhow::ensure!(!bucket.is_empty(), "listing prefix must name a bucket");
                return Ok((backend, bucket.to_owned(), Vec::new()));
            }
            _ => anyhow::bail!("unsupported credential-scoped control request"),
        },
        _ => anyhow::bail!("unsupported credential-scoped request"),
    };
    Ok((object.backend, object.bucket.clone(), vec![object]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use talon_core::{NamespaceCacheConfig, ObjectStat};

    #[derive(Default)]
    struct Origin {
        reads: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl BackendStore for Origin {
        async fn put(&self, _: &ObjectId, _: Bytes) -> talon_core::Result<Version> {
            Ok(Version::new("v1"))
        }
        async fn delete(&self, _: &ObjectId) -> talon_core::Result<()> {
            Ok(())
        }
        async fn head(&self, _: &ObjectId) -> talon_core::Result<ObjectStat> {
            Ok(ObjectStat {
                len: 64,
                version: Version::new("v1"),
            })
        }
        async fn fetch_range(
            &self,
            _: &ObjectId,
            offset: u64,
            len: u64,
        ) -> talon_core::Result<Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Ok(Bytes::from(
                (offset..offset + len).map(|n| n as u8).collect::<Vec<_>>(),
            ))
        }
        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            _: Option<&Version>,
        ) -> talon_core::Result<Bytes> {
            self.fetch_range(object, offset, len).await
        }
    }
    fn config() -> WorkerConfig {
        WorkerConfig {
            small_object_threshold_bytes: 0,
            stale_gc_enabled: false,
            ownership_gc_enabled: false,
            async_eviction_enabled: false,
            block_size: 16,
            capacity_bytes: 1024 * disk_unit(),
            l1_capacity_bytes: 0,
            l2_page_size_bytes: 4,
            backend: Some("s3".into()),
            page_tti_hours: 0,
            page_access_checkpoint_interval_minutes: 1,
            page_gc_interval_minutes: 10,
            background_io_max_mb_per_sec: 0,
            background_delete_max_per_sec: 0,
            ..Default::default()
        }
    }

    async fn open_with_reset(
        root: &Path,
        cfg: &WorkerConfig,
        enabled: bool,
    ) -> anyhow::Result<Worker> {
        use crate::cache_reset::{classify_open_error, open_or_reset};
        let lock = Arc::new(CacheRootLock::acquire(root)?);
        let cfg = &WorkerConfig {
            reset_incompatible_cache: enabled,
            ..cfg.clone()
        };
        open_or_reset(lock, cfg, |lock| async move {
            lock.load_identity(
                &cfg.cluster_id,
                cfg.node_id.as_deref(),
                cfg.block_size,
                cfg.l2_page_size_bytes,
            )
            .map_err(classify_open_error)?;
            Worker::open_namespaces(
                cfg,
                lock,
                Arc::new(Origin::default()),
                WorkerMetrics::new(0),
            )
            .map_err(classify_open_error)
        })
        .await
    }

    async fn write_hash_addressed_catalog(root: &Path, scope: &Path) {
        struct LegacyCatalog;
        impl talon_journal::Machine for LegacyCatalog {
            type Record = Bytes;
            type SnapshotRecord = ();
            type Snapshot = std::iter::Empty<std::io::Result<Bytes>>;

            fn encoded_len(record: &Bytes) -> std::io::Result<usize> {
                Ok(record.len())
            }
            fn encode(record: &Bytes) -> std::io::Result<Bytes> {
                Ok(record.clone())
            }
            fn decode(bytes: &[u8]) -> std::io::Result<Bytes> {
                Ok(Bytes::copy_from_slice(bytes))
            }
            fn apply(&mut self, _: u64, _: Bytes) -> std::io::Result<()> {
                Ok(())
            }
            fn snapshot(&self) -> std::io::Result<Self::Snapshot> {
                Ok(std::iter::empty())
            }
            fn decode_snapshot(_: &[u8]) -> std::io::Result<()> {
                Ok(())
            }
            fn restore(&mut self, _: ()) -> std::io::Result<()> {
                Ok(())
            }
        }

        // Write the historical registration in a valid journal frame.
        let relative = scope
            .strip_prefix(root)
            .unwrap()
            .join(crate::store::catalog::DIRECTORY);
        let lock = Arc::new(CacheRootLock::acquire(root).unwrap());
        let service = crate::store::catalog::service(lock).unwrap();
        let writer = service
            .open_stream(relative, LegacyCatalog, Default::default())
            .unwrap();
        writer
            .append(
                Bytes::from_static(br#"{"Store":{"path":"paged","page_size":4}}"#),
                talon_journal::Ack::Durable,
            )
            .await
            .unwrap();
        drop((writer, service));
        talon_journal::JournalService::wait_for_retiring(root).unwrap();
    }

    #[tokio::test]
    async fn incompatible_cache_reset_covers_layout_geometry_and_journal_formats() {
        for case in [
            "namespace-geometry",
            "small-routing",
            "flat-layout",
            "root-catalog",
            "whole-without-journal",
            "paged-without-journal",
            "journal-version",
            "hash-addressed-catalog",
            "small-journal-version",
            "legacy-small",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config();
            cfg.small_object_threshold_bytes = 8;
            cfg.small_object_segment_bytes = 128 << 10;
            cfg.namespaces.insert("late".into(), Default::default());
            let root = Arc::new(open_with_reset(dir.path(), &cfg, false).await.unwrap());
            root.commit_fetched_page(&block(16), PageIndex(0), 16, Bytes::from_static(b"data"))
                .await
                .unwrap();
            let scope = format!("v1-{}", "a".repeat(64));
            // Persist a credential scope too, so a reset must remove more than shared data.
            let scoped = root
                .registry()
                .unwrap()
                .resolve(
                    &NamespaceId::named("late"),
                    Some(scope.parse().unwrap()),
                    Arc::new(Origin::default()),
                )
                .await
                .unwrap();
            drop(scoped);
            drop(root);
            talon_journal::JournalService::wait_for_retiring(dir.path()).unwrap();
            let identity = std::fs::read(dir.path().join("worker_identity")).unwrap();
            let shared = dir.path().join("late/shared");
            match case {
                "namespace-geometry" => {
                    std::fs::write(shared.join("cache_geometry.json"), b"[16,8]").unwrap()
                }
                "small-routing" => {
                    std::fs::write(shared.join("small-routing.json"), b"[2,8]").unwrap()
                }
                "flat-layout" => std::fs::create_dir_all(dir.path().join("ab/old")).unwrap(),
                "root-catalog" => {
                    std::fs::create_dir(dir.path().join(crate::store::catalog::DIRECTORY)).unwrap()
                }
                "whole-without-journal" | "paged-without-journal" => {
                    std::fs::remove_dir_all(shared.join(crate::store::catalog::DIRECTORY)).unwrap();
                    if case == "paged-without-journal" {
                        std::fs::remove_dir_all(shared.join("whole")).unwrap();
                    }
                }
                "journal-version" => {
                    std::fs::write(shared.join(".paged-catalog/CURRENT"), b"future version")
                        .unwrap()
                }
                "hash-addressed-catalog" => {
                    std::fs::remove_dir_all(shared.join(crate::store::catalog::DIRECTORY)).unwrap();
                    std::fs::remove_dir(shared.join("whole")).unwrap();
                    std::fs::remove_dir(shared.join("paged")).unwrap();
                    write_hash_addressed_catalog(dir.path(), &shared).await;
                }
                "small-journal-version" => {
                    std::fs::write(shared.join("small/metadata/CURRENT"), b"future version")
                        .unwrap()
                }
                "legacy-small" => std::fs::write(shared.join("small/MANIFEST"), b"legacy").unwrap(),
                _ => unreachable!(),
            }
            let sentinel = dir.path().join(".residual-metadata");
            std::fs::write(&sentinel, b"old").unwrap();
            let error = open_with_reset(dir.path(), &cfg, false)
                .await
                .err()
                .unwrap();
            assert!(
                error.is::<crate::cache_reset::IncompatibleCache>(),
                "{case}: {error:#}"
            );
            assert!(sentinel.exists(), "{case}");
            let worker = Arc::new(
                open_with_reset(dir.path(), &cfg, true)
                    .await
                    .unwrap_or_else(|error| panic!("{case}: {error:#}")),
            );
            assert!(!sentinel.exists(), "{case}");
            assert!(!dir.path().join("late/scopes").exists(), "{case}");
            assert!(
                worker
                    .namespace_runtimes()
                    .iter()
                    .all(|worker| worker.index.is_empty()),
                "{case}"
            );
            assert_eq!(
                std::fs::read(dir.path().join("worker_identity")).unwrap(),
                identity,
                "{case}"
            );
            assert!(CacheRootLock::acquire(dir.path()).is_err(), "{case}");
        }
    }

    #[tokio::test]
    async fn default_small_store_resets_previously_disabled_routing() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = WorkerConfig {
            block_size: 16,
            l2_page_size_bytes: 4,
            backend: Some("s3".into()),
            capacity_bytes: 256 << 20,
            ..Default::default()
        };
        cfg.validate().unwrap();
        let old = WorkerConfig {
            small_object_threshold_bytes: 0,
            ..cfg.clone()
        };
        let root = open_with_reset(dir.path(), &old, false).await.unwrap();
        root.commit_fetched_page(&block(16), PageIndex(0), 16, Bytes::from_static(b"data"))
            .await
            .unwrap();
        drop(root);

        let identity = std::fs::read(dir.path().join("worker_identity")).unwrap();
        cfg.reset_incompatible_cache = false;
        let error = open_with_reset(dir.path(), &cfg, cfg.reset_incompatible_cache)
            .await
            .err()
            .unwrap();
        assert!(error.is::<crate::cache_reset::IncompatibleCache>());
        let retained = open_with_reset(dir.path(), &old, false).await.unwrap();
        assert!(retained
            .paged
            .as_ref()
            .unwrap()
            .has_page(&block(16), PageIndex(0)));
        drop(retained);

        cfg.reset_incompatible_cache = WorkerConfig::default().reset_incompatible_cache;
        let worker = open_with_reset(dir.path(), &cfg, cfg.reset_incompatible_cache)
            .await
            .unwrap();
        assert!(worker.small.is_some());
        assert_eq!(
            std::fs::read(dir.path().join("worker_identity")).unwrap(),
            identity
        );
        assert!(worker.accepts_small(&block(16), 8));
        assert!(!worker
            .paged
            .as_ref()
            .unwrap()
            .has_page(&block(16), PageIndex(0)));
        assert_eq!(
            serde_json::from_slice::<(u32, u64)>(
                &std::fs::read(dir.path().join("default/shared/small-routing.json")).unwrap()
            )
            .unwrap(),
            (1, 1 << 20)
        );
    }

    #[tokio::test]
    async fn compatible_cache_reset_mode_preserves_identity_and_cached_payload() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let root = open_with_reset(dir.path(), &cfg, false).await.unwrap();
        root.commit_fetched_page(&block(16), PageIndex(0), 16, Bytes::from_static(b"data"))
            .await
            .unwrap();
        drop(root);
        let identity = std::fs::read(dir.path().join("worker_identity")).unwrap();
        let reopened = open_with_reset(dir.path(), &cfg, true).await.unwrap();
        assert_eq!(
            std::fs::read(dir.path().join("worker_identity")).unwrap(),
            identity
        );
        assert_eq!(
            reopened
                .paged
                .as_ref()
                .unwrap()
                .get_page_bytes(&block(16), PageIndex(0), 4)
                .await
                .unwrap()
                .as_ref(),
            b"data"
        );
    }

    #[tokio::test]
    async fn legacy_paged_cache_requires_a_new_root_without_migration() {
        let dir = tempfile::tempdir().unwrap();
        // Bind current routing first so this fixture specifically exercises
        // rejection of paged data without journal metadata.
        let cfg = config();
        let root = dir.path().join("default/shared");
        std::fs::create_dir_all(&root).unwrap();
        cache_routing::open_small_store(
            &root,
            crate::small_store::SmallStoreOptions {
                threshold: cfg.small_object_threshold_bytes,
                segment_size: cfg.small_object_segment_bytes,
                capacity: cfg.capacity_bytes,
                compact: false,
            },
            None,
            None,
            None,
        )
        .unwrap();
        let legacy = PagedBlockStore::open(dir.path().join("default/shared/paged"), 4).unwrap();
        legacy.write_sidecar(&block(16), 16).unwrap();
        legacy
            .put_page(&block(16), PageIndex(0), Bytes::from_static(b"data"))
            .unwrap();
        let lock = Arc::new(CacheRootLock::acquire(dir.path()).unwrap());
        let error = Worker::open_namespaces(
            &cfg,
            lock,
            Arc::new(Origin::default()),
            WorkerMetrics::new(0),
        )
        .err()
        .unwrap();
        assert!(error
            .to_string()
            .contains("legacy migration is not supported"));
        assert!(
            legacy.has_page(&block(16), PageIndex(0)),
            "rejected old caches are untouched"
        );
    }
    fn open(root: &Path, config: &WorkerConfig, backend: Arc<Origin>) -> Arc<Worker> {
        let lock = Arc::new(CacheRootLock::acquire(root).unwrap());
        Arc::new(
            Worker::open_namespaces(
                config,
                lock,
                backend,
                WorkerMetrics::new(config.capacity_bytes),
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn unready_request_does_not_open_a_cold_namespace() {
        use talon_transport::{data, DataErrorCode, FrameHeader, HEADER_LEN};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = tempfile::tempdir().unwrap();
        let config = config();
        let worker = open(dir.path(), &config, Arc::default());
        let runtime = worker.default_runtime();
        let obs = Arc::new(
            crate::WorkerObservability::new(
                "test".into(),
                talon_core::NodeInfo {
                    id: talon_core::NodeId::new("worker"),
                    role: talon_core::NodeRole::Worker,
                    address: "localhost:7001".into(),
                },
                "localhost:8001".into(),
                config.capacity_bytes,
                runtime.index.clone(),
                runtime.inflight.clone(),
            )
            .unwrap(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_worker = worker.clone();
        let server_obs = obs.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            crate::tokio_conn::handle_conn(stream, server_worker, server_obs)
                .await
                .unwrap();
        });
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = data::encode_namespace_request(
            7,
            &data::NamespaceScopedRange {
                namespace: NamespaceId::named("cold"),
                request: request(),
            },
        )
        .unwrap();
        for ready in [false, true] {
            obs.readiness().set_backend_ready(ready);
            obs.readiness().set_store_ready(ready);
            obs.readiness().set_control_registered(ready);
            stream.write_all(&request).await.unwrap();
            let mut header = [0; HEADER_LEN];
            stream.read_exact(&mut header).await.unwrap();
            let header = FrameHeader::decode(&header).unwrap();
            assert_eq!(header.request_id, 7);
            let mut reply = vec![0; header.length as usize];
            stream.read_exact(&mut reply).await.unwrap();
            if !ready {
                assert_eq!(
                    data::decode_error_payload(&reply).code,
                    DataErrorCode::Unavailable
                );
            }
            assert_eq!(
                worker
                    .namespace_runtimes()
                    .iter()
                    .any(|runtime| runtime.namespace().effective_name() == "cold"),
                ready
            );
        }
        drop(stream);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn compact_exact_pin_and_eviction_preserve_ordinary_block_policy() {
        let dir = tempfile::tempdir().unwrap();
        let config = WorkerConfig {
            backend: Some("s3".into()),
            block_size: 1 << 20,
            capacity_bytes: 16 << 20,
            l2_page_size_bytes: 0,
            small_object_threshold_bytes: 128 << 10,
            small_object_segment_bytes: 2 << 20,
            ..Default::default()
        };
        config.validate().unwrap();
        let root = open(dir.path(), &config, Arc::default());
        let worker = root
            .for_namespace(&NamespaceId::named("compact"))
            .await
            .unwrap();
        let block = block(config.block_size);
        let request = RangeRequest {
            len: u64::from(config.block_size),
            ..request()
        };
        worker
            .serve_exact(&request, &block.version, 2 << 20)
            .await
            .unwrap();
        let exact = CacheUnit::ExactRange(block.clone());
        let pin = worker.lru.pin_guard(exact.clone()).unwrap();
        worker
            .serve_versioned(&request, &block.version, 2 << 20)
            .await
            .unwrap();
        drop(pin);

        assert_eq!(worker.index.policy_block_get(&block).unwrap().units, 1);
        let ordinary = CacheUnit::Whole(block.clone());
        let candidates = worker
            .lru
            .block_candidates(&block)
            .into_iter()
            .filter(|candidate| candidate.unit == ordinary)
            .collect();
        worker.unlink_units(candidates, 2).await;
        assert!(worker.index.get(&block).is_none());
        assert!(worker.index.policy_block_get(&block).is_none());
        assert!(worker.small.as_ref().unwrap().contains(&exact));

        let candidates = worker.lru.block_candidates(&block);
        assert_eq!(candidates.len(), 1);
        worker.unlink_units(candidates, 2).await;
        assert_eq!(worker.lru.len(), 0);
        assert_eq!(worker.lru.total_bytes(), 0);
    }

    #[tokio::test]
    async fn unified_config_applies_hot_fields_and_reports_restart_changes() {
        use crate::dynamic_config::DynamicConfig;
        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let root = open(dir.path(), &cfg, Arc::default());
        let a = root.for_namespace(&NamespaceId::named("a")).await.unwrap();
        // Keep fixture settings below the file layer; the file owns listen and TTI.
        let env = talon_core::WorkerConfigPatch::default();
        let cli = talon_core::WorkerConfigPatch::default();
        let startup =
            talon_core::WorkerConfig::resolve(Default::default(), env.clone(), cli.clone())
                .unwrap();
        let mut state = DynamicConfig::new(startup.clone(), env, cli);
        assert!(state.apply_runtime(
            r#""listen" = "127.0.0.1:9001"
"paged_miss_run_concurrency" = 2
"namespaces" = { "a" = { "page_tti_hours" = 1 } }
[broker]
broker_endpoint = "https://broker.example/exchange?token=private-marker"
timeout_ms = 17
azure_account = "brokeraccount"
"#,
            &root
        ));
        let status = state.status();
        assert_eq!(a.current_tti_ms(), 3_600_000);
        assert_eq!(a.current_paged_miss_run_concurrency(), 2);
        assert!(status.restart_required);
        assert_eq!(
            status.pending_restart_fields,
            vec![
                "advertise_addr",
                "broker",
                "credential_broker_timeout_ms",
                "credential_endpoint",
                "listen"
            ]
        );
        assert!(!serde_json::to_string(&status)
            .unwrap()
            .contains("private-marker"));
        assert_eq!(
            status.effective_config.as_ref().unwrap()["listen"],
            startup.listen
        );
        assert_eq!(
            status.desired_config.as_ref().unwrap()["listen"],
            "127.0.0.1:9001"
        );
        assert!(status.applied_hash.is_none());
        assert!(status.observed_hash.is_some());
        assert!(!state.apply_runtime(
            r#""background_task_concurrency" = 0
"#,
            &root
        ));
        assert_eq!(state.status().desired_config, status.desired_config);
        assert_eq!(a.current_paged_miss_run_concurrency(), 2);
        for field in ["node_id", "advertise_addr"] {
            let text = format!("{field} = \"shared-node\"\npaged_miss_run_concurrency = 9\n");
            assert!(!state.apply_runtime(&text, &root));
            assert!(state.status().last_error.as_ref().unwrap().contains(field));
            assert_eq!(state.status().desired_config, status.desired_config);
            assert_eq!(state.status().effective_config, status.effective_config);
            assert_eq!(state.status().observed_hash, status.observed_hash);
            assert_eq!(a.current_paged_miss_run_concurrency(), 2);
        }
        assert!(state.apply_runtime("", &root));
        assert!(!state.status().restart_required);
        assert!(state.status().applied_hash.is_some());
        assert_eq!(a.current_tti_ms(), startup.page_tti_hours * 3_600_000);
    }

    #[tokio::test]
    async fn watched_rate_limit_overrides_have_the_same_startup_and_reload_bounds() {
        use crate::dynamic_config::DynamicConfig;
        use std::fmt::Write;
        use talon_core::dynamic_config::WorkerConfigDocument;

        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let root = open(dir.path(), &cfg, Arc::default());
        let mut state = DynamicConfig::new(
            WorkerConfig::resolve(Default::default(), Default::default(), Default::default())
                .unwrap(),
            Default::default(),
            Default::default(),
        );
        let invalid_name = "[rate_limits.overrides.\"bad/name\"]\nread_iops = { rate = 10 }";
        let mut too_many = "[rate_limits.overrides]\n".to_string();
        for index in 0..4097 {
            writeln!(too_many, "n{index} = {{}}").unwrap();
        }
        for (text, reason) in [
            (invalid_name, "namespace name must contain only"),
            (too_many.as_str(), "too many namespace overrides"),
        ] {
            let document = WorkerConfigDocument::parse(text).unwrap();
            let startup_error =
                WorkerConfig::resolve(document.patch, Default::default(), Default::default())
                    .unwrap_err();
            assert!(
                startup_error.to_string().contains(reason),
                "{startup_error}"
            );
            assert!(!state.apply_runtime(text, &root));
            assert_eq!(
                state.status().last_error.as_deref(),
                Some("worker configuration validation failed")
            );
        }
    }

    #[tokio::test]
    async fn watched_reload_rejects_an_oversized_namespace_map() {
        use crate::dynamic_config::DynamicConfig;
        use std::fmt::Write;

        let dir = tempfile::tempdir().unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        let mut state = DynamicConfig::new(
            WorkerConfig::default(),
            Default::default(),
            Default::default(),
        );
        assert!(state.apply_runtime("", &root));
        let applied = state.status().applied_hash.unwrap();

        let mut text = "[namespaces]\n".to_owned();
        for index in 0..4097 {
            writeln!(text, "n{index} = {{}}").unwrap();
        }
        assert!(!state.apply_runtime(&text, &root));
        let status = state.status();
        assert_eq!(
            status.last_error.as_deref(),
            Some("worker configuration validation failed")
        );
        assert_eq!(status.applied_hash.as_deref(), Some(applied.as_str()));
    }

    #[tokio::test]
    async fn watched_reload_resolves_single_watermark_overrides() {
        use crate::dynamic_config::DynamicConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let root = open(dir.path(), &cfg, Arc::default());
        let mut standalone = DynamicConfig::default();
        let mut watched = DynamicConfig::new(cfg, Default::default(), Default::default());
        let text = "async_eviction_high_watermark = 0.95";
        assert!(!standalone.apply_runtime(text, &root));
        assert!(standalone.status().applied_hash.is_none());
        assert!(watched.apply_runtime(text, &root));
        let tuning = watched.status().config.unwrap();
        assert_eq!(tuning.async_eviction_high_watermark, Some(0.95));
        assert_eq!(
            tuning.async_eviction_low_watermark,
            Some(WorkerConfig::default().async_eviction_low_watermark)
        );
    }

    #[tokio::test]
    async fn watched_policy_treats_reordered_and_duplicate_grants_as_unchanged() {
        use crate::dynamic_config::DynamicConfig;

        let dir = tempfile::tempdir().unwrap();
        let policy = dir.path().join("policy.toml");
        let write_policy = |grants: &str| {
            std::fs::write(
                &policy,
                format!("version = 1\n[[workers]]\nnode_id = 'worker-a'\ngrants = [{grants}]"),
            )
            .unwrap();
        };
        write_policy("'s3/bucket/a', 's3/bucket/b'");
        let env = talon_core::WorkerConfigPatch {
            namespace_policy_path: Some(policy.clone()),
            ..Default::default()
        };
        let startup =
            WorkerConfig::resolve(Default::default(), env.clone(), Default::default()).unwrap();
        let cache = dir.path().join("cache");
        std::fs::create_dir(&cache).unwrap();
        let root = open(&cache, &config(), Arc::default());
        let mut state = DynamicConfig::new(startup, env, Default::default());
        assert!(state.apply_runtime("", &root));
        let applied = state.status().applied_hash.unwrap();

        write_policy("'s3/bucket/b', 's3/bucket/a'");
        assert!(state.apply_runtime("", &root));
        assert!(!state.status().restart_required);
        assert_eq!(
            state.status().applied_hash.as_deref(),
            Some(applied.as_str())
        );

        write_policy("'s3/bucket/b', 's3/bucket/a', 's3/bucket/b'");
        assert!(state.apply_runtime("", &root));
        assert!(state.status().pending_restart_fields.is_empty());
        assert_eq!(
            state.status().applied_hash.as_deref(),
            Some(applied.as_str())
        );

        write_policy("'s3/bucket/a'");
        assert!(state.apply_runtime("", &root));
        let status = state.status();
        assert!(status.restart_required);
        assert_eq!(status.pending_restart_fields, ["namespace_policy"]);
        assert!(status.applied_hash.is_none());
    }

    #[tokio::test]
    async fn unchanged_config_rechecks_external_policy_and_recovers_after_errors() {
        use crate::dynamic_config::DynamicConfig;
        use talon_core::dynamic_config::WorkerConfigDocument;
        let dir = tempfile::tempdir().unwrap();
        let policy = dir.path().join("policy.toml");
        let base_policy = "version = 1\n";
        std::fs::write(&policy, base_policy).unwrap();
        let env = talon_core::WorkerConfigPatch {
            namespace_policy_path: Some(policy.clone()),
            async_eviction_high_watermark: Some(0.9),
            ..Default::default()
        };
        let text = "async_eviction_low_watermark = 0.75\nasync_eviction_high_watermark = 0.7\n";
        let startup = WorkerConfig::resolve(
            WorkerConfigDocument::parse(text).unwrap().patch,
            env.clone(),
            Default::default(),
        )
        .unwrap();
        assert_eq!(startup.async_eviction_high_watermark, 0.9);
        let cache = dir.path().join("cache");
        std::fs::create_dir(&cache).unwrap();
        let root = open(&cache, &config(), Arc::default());
        let mut state = DynamicConfig::new(startup, env, Default::default());

        assert!(state.apply_runtime(text, &root));
        let applied = state.status().applied_hash.unwrap();
        std::fs::write(&policy, "version = 99\n").unwrap();
        assert!(!state.apply_runtime(text, &root));
        assert!(state.status().last_error.is_some());
        assert_eq!(
            state.status().applied_hash.as_deref(),
            Some(applied.as_str())
        );

        std::fs::write(&policy, "version = 1\n[[workers]]\nnode_id = 'worker-a'\n").unwrap();
        assert!(state.apply_runtime(text, &root));
        assert_eq!(
            state.status().pending_restart_fields,
            vec!["namespace_policy"]
        );
        assert!(state.status().last_error.is_none());
        assert_eq!(
            state.status().observed_hash.as_deref(),
            Some(applied.as_str())
        );

        std::fs::remove_file(&policy).unwrap();
        assert!(!state.apply_runtime(text, &root));
        assert!(state.status().last_error.is_some());
        std::fs::write(&policy, base_policy).unwrap();
        assert!(state.apply_runtime(text, &root));
        assert!(state.status().last_error.is_none());
        assert_eq!(
            state.status().applied_hash.as_deref(),
            Some(applied.as_str())
        );
    }

    #[tokio::test]
    async fn unified_config_reloads_an_existing_broker_endpoint() {
        use crate::dynamic_config::DynamicConfig;

        let old = "[broker]\nbroker_endpoint = 'https://broker-a.example/exchange'";
        let new =
            "[broker]\nbroker_endpoint = 'https://broker-b.example/exchange?token=private-marker'";
        let startup = talon_core::WorkerConfig::resolve(
            talon_core::WorkerConfigPatch::from_toml(old).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let endpoint = Arc::new(arc_swap::ArcSwap::from_pointee(
            startup.credential_endpoint.clone().unwrap(),
        ));
        let dir = tempfile::tempdir().unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        let mut state = DynamicConfig::new(startup, Default::default(), Default::default())
            .with_broker_endpoint(Some(endpoint.clone()));
        assert!(state.apply_runtime(old, &root));
        assert!(state.apply_runtime(new, &root));
        let active = endpoint.load_full();
        assert_eq!(
            active.expose(),
            "https://broker-b.example/exchange?token=private-marker"
        );
        assert!(!state.status().restart_required);
        assert!(state.status().applied_hash.is_some());
        assert!(!serde_json::to_string(&state.status())
            .unwrap()
            .contains("private-marker"));

        assert!(!state.apply_runtime("[broker]\nbroker_endpoint = 'ftp://broker.example/'", &root));
        assert_eq!(endpoint.load().expose(), active.expose());
        assert!(state.apply_runtime("", &root));
        assert_eq!(
            state.status().pending_restart_fields,
            ["credential_endpoint"]
        );
        assert_eq!(endpoint.load().expose(), active.expose());

        assert!(state.apply_runtime(old, &root));
        assert_eq!(
            endpoint.load().expose(),
            "https://broker-a.example/exchange"
        );
        assert!(!state.status().restart_required);
    }

    #[tokio::test]
    async fn configmap_symlink_reload_preserves_last_good_and_accepts_rollback() {
        use crate::dynamic_config::{reload_once, DynamicConfig};
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        std::fs::create_dir(&cache).unwrap();
        let root = open(&cache, &config(), Arc::default());
        let a = root.for_namespace(&NamespaceId::named("a")).await.unwrap();
        let b = root.for_namespace(&NamespaceId::named("b")).await.unwrap();
        let status = Arc::new(
            crate::WorkerObservability::new(
                "cluster".into(),
                talon_core::NodeInfo {
                    id: talon_core::NodeId::new("worker"),
                    role: talon_core::NodeRole::Worker,
                    address: "localhost:7001".into(),
                },
                "localhost:8001".into(),
                config().capacity_bytes,
                root.index.clone(),
                root.inflight.clone(),
            )
            .unwrap(),
        );
        status.attach_namespace_runtime(&root);
        let projected = dir.path().join("projected");
        std::fs::create_dir(&projected).unwrap();
        for (name, text) in [
            (
                "first",
                r#""paged_miss_run_concurrency" = 2
"namespaces" = { "a" = { "page_tti_hours" = 1 } }
"#,
            ),
            (
                "second",
                r#""paged_miss_run_concurrency" = 3
"namespaces" = { "a" = { "page_tti_hours" = 2 } }
"#,
            ),
            (
                "invalid",
                r#""unsupported" = "changed"
"#,
            ),
            ("empty", ""),
        ] {
            std::fs::create_dir(projected.join(name)).unwrap();
            std::fs::write(projected.join(name).join("worker.toml"), text).unwrap();
        }
        symlink("first", projected.join("..data")).unwrap();
        symlink("..data/worker.toml", projected.join("worker.toml")).unwrap();
        let replace = |name: &str| {
            symlink(name, projected.join("..data_tmp")).unwrap();
            std::fs::rename(projected.join("..data_tmp"), projected.join("..data")).unwrap();
        };
        let file = projected.join("worker.toml");
        let mut dynamic = DynamicConfig::default();
        reload_once(&file, &mut dynamic, &root, &status).await;
        let first_hash = status.config_reload_status().applied_hash.unwrap();
        assert_eq!(a.current_tti_ms(), 3_600_000);
        assert_eq!(a.current_paged_miss_run_concurrency(), 2);
        assert_eq!(b.current_tti_ms(), 0);
        replace("second");
        reload_once(&file, &mut dynamic, &root, &status).await;
        let second_hash = status.config_reload_status().applied_hash.unwrap();
        assert_ne!(first_hash, second_hash);
        assert_eq!(a.current_tti_ms(), 7_200_000);
        replace("invalid");
        reload_once(&file, &mut dynamic, &root, &status).await;
        assert!(status.config_reload_status().last_error.is_some());
        assert_eq!(
            status.config_reload_status().applied_hash.as_ref(),
            Some(&second_hash)
        );
        assert_eq!(a.current_paged_miss_run_concurrency(), 3);
        std::fs::remove_file(&file).unwrap();
        reload_once(&file, &mut dynamic, &root, &status).await;
        assert_eq!(
            status.config_reload_status().applied_hash.as_ref(),
            Some(&second_hash)
        );
        symlink("..data/worker.toml", &file).unwrap();
        replace("first");
        reload_once(&file, &mut dynamic, &root, &status).await;
        assert_eq!(
            status.config_reload_status().applied_hash.as_ref(),
            Some(&first_hash)
        );
        assert!(status.config_reload_status().last_error.is_none());
        assert_eq!(a.current_tti_ms(), 3_600_000);
        assert_eq!(status.status().labels["config_hash"], first_hash);
        assert!(!status.status().labels.contains_key("config_error"));
        let settings = root
            .effective_namespace_settings(
                &NamespaceId::named("a"),
                status.config_reload_status().config.as_ref(),
            )
            .unwrap();
        assert_eq!(settings.page_tti_hours, Some(1));
        replace("empty");
        reload_once(&file, &mut dynamic, &root, &status).await;
        assert_eq!(a.current_tti_ms(), 0);
        assert_eq!(
            a.current_paged_miss_run_concurrency(),
            config().paged_miss_run_concurrency
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(crate::serve_admin(listener, status.clone()));
        for path in ["/api/v1/config", "/api/v1/namespaces/a/config"] {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream
                .write_all(
                    format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 200 OK"));
            let json: serde_json::Value =
                serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap()).unwrap();
            assert_eq!(
                json["applied_hash"],
                status.config_reload_status().applied_hash.unwrap()
            );
        }
        server.abort();
    }

    #[tokio::test]
    async fn namespace_rules_reload_existing_and_future_names() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let root = open(dir.path(), &cfg, Arc::default());
        let existing = root
            .for_namespace(&NamespaceId::named("prod-a"))
            .await
            .unwrap();
        let other = root
            .for_namespace(&NamespaceId::named("dev-a"))
            .await
            .unwrap();
        let mut state =
            crate::dynamic_config::DynamicConfig::new(cfg, Default::default(), Default::default());
        let text = r#"
[[namespace_rules]]
pattern = "prod-*"
config = { page_tti_hours = 1, rate_limits = { read_iops = { rate = 1 } } }
"#;
        assert!(state.apply_runtime(text, &root));
        assert!(!state
            .status()
            .pending_restart_fields
            .contains(&"namespace_rules".to_string()));
        assert_eq!(existing.current_tti_ms(), 3_600_000);
        assert_eq!(other.current_tti_ms(), 0);
        let future = root
            .for_namespace(&NamespaceId::named("prod-future"))
            .await
            .unwrap();
        assert_eq!(future.current_tti_ms(), 3_600_000);
        let limiter = root.rate_limiter();
        assert!(limiter.admit(&NamespaceId::named("prod-future"), 1).is_ok());
        assert!(limiter
            .admit(&NamespaceId::named("prod-future"), 1)
            .is_err());
        assert!(!state.apply_runtime(
            "[[namespace_rules]]\npattern = 'bad/path'\nconfig = {}",
            &root
        ));
        assert_eq!(existing.current_tti_ms(), 3_600_000);
        let cold = text.replace(
            "page_tti_hours = 1,",
            "page_gc_interval_minutes = 7, page_tti_hours = 1,",
        );
        assert!(!state.apply_runtime(&cold, &root));
        assert_eq!(existing.current_tti_ms(), 3_600_000);
        assert!(state.apply_runtime("", &root));
        assert_eq!(existing.current_tti_ms(), 0);
        assert_eq!(future.current_tti_ms(), 0);
        assert!(limiter.admit(&NamespaceId::named("prod-future"), 1).is_ok());
    }

    #[tokio::test]
    async fn namespace_dynamic_tuning_isolates_existing_scopes_and_future_runtimes() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config();
        cfg.background_io_max_mb_per_sec = 0;
        cfg.background_delete_max_per_sec = 0;
        cfg.rate_limits = serde_json::from_value(
            serde_json::json!({"enabled":true,"default":{"read_iops":{"rate":1}}}),
        )
        .unwrap();
        let root = open(dir.path(), &cfg, Arc::default());
        let a = root.for_namespace(&NamespaceId::named("a")).await.unwrap();
        let b = root.for_namespace(&NamespaceId::named("b")).await.unwrap();
        assert!(root
            .rate_limiter()
            .admit(&NamespaceId::named("b"), 1)
            .is_ok());
        assert!(root
            .rate_limiter()
            .admit(&NamespaceId::named("b"), 1)
            .is_err());
        let mut dynamic = crate::dynamic_config::DynamicConfig::default();
        let text = r#"paged_miss_run_concurrency = 2
background_scan_batch_size = 7
background_delete_batch_size = 3
background_io_max_mb_per_sec = 4
background_delete_max_per_sec = 5
[namespaces.a]
page_tti_hours = 1
rate_limits = { read_iops = { rate = 2 } }
[namespaces.late]
page_tti_hours = 2
"#;
        assert!(dynamic.apply_runtime(text, &root));
        assert_eq!(a.current_tti_ms(), 3_600_000);
        assert_eq!(a.current_paged_miss_run_concurrency(), 2);
        assert_eq!(a.maintenance_batch_limits(), (7, 3));
        assert_eq!(b.current_tti_ms(), 0);
        assert_eq!(b.current_paged_miss_run_concurrency(), 2);
        assert_eq!(b.maintenance_batch_limits(), (7, 3));
        assert!(
            root.rate_limiter()
                .admit(&NamespaceId::named("b"), 1)
                .is_err(),
            "updating a must preserve b's consumed credits"
        );
        assert!(root
            .rate_limiter()
            .admit(&NamespaceId::named("a"), 1)
            .is_ok());
        assert!(root
            .rate_limiter()
            .admit(&NamespaceId::named("a"), 1)
            .is_ok());
        assert!(root
            .rate_limiter()
            .admit(&NamespaceId::named("a"), 1)
            .is_err());
        let late = root
            .for_namespace(&NamespaceId::named("late"))
            .await
            .unwrap();
        assert_eq!(late.current_tti_ms(), 7_200_000);
        assert_eq!(late.page_gc_metrics.tti_seconds.get(), 7200.0);
        assert_eq!(late.current_paged_miss_run_concurrency(), 2);
        let scoped = root
            .registry()
            .unwrap()
            .resolve(
                &NamespaceId::named("a"),
                Some(scope('c')),
                Arc::new(Origin::default()),
            )
            .await
            .unwrap();
        assert_eq!(scoped.current_tti_ms(), 3_600_000);
        assert!(Arc::ptr_eq(
            a.background_budget.as_ref().unwrap(),
            scoped.background_budget.as_ref().unwrap()
        ));
        assert!(Arc::ptr_eq(
            a.background_budget.as_ref().unwrap(),
            b.background_budget.as_ref().unwrap()
        ));
        a.page_clock.set(10000);
        b.page_clock.set(10000);
        read(&a).await;
        read(&b).await;
        a.page_clock.set(3_610_001);
        b.page_clock.set(3_610_001);
        assert!(a.gc_once().await.reclaimed > 0);
        assert_eq!(b.gc_once().await.reclaimed, 0);
    }

    fn request() -> RangeRequest {
        RangeRequest {
            object: ObjectId::new(Backend::S3, "bucket", "object"),
            offset: 0,
            len: 4,
        }
    }
    fn block(size: u32) -> BlockId {
        BlockId::new(request().object, 0, size, Version::new("v1"))
    }

    /// Synthetic filesystem benchmark, not a UAT readiness measurement. Run in
    /// release mode with TMPDIR on the benchmark disk; never evicts host caches.
    #[tokio::test]
    #[ignore = "manual filesystem recovery benchmark"]
    async fn benchmark_cache_startup() {
        let count: usize = std::env::var("TALON_RECOVERY_BENCH_BLOCKS")
            .unwrap_or_else(|_| "100000".into())
            .parse()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let cfg = WorkerConfig {
            block_size: 256 << 20,
            l2_page_size_bytes: 1 << 20,
            capacity_bytes: 1 << 40,
            ..config()
        };
        drop(open(dir.path(), &cfg, Arc::default()));
        let paged =
            PagedBlockStore::open(dir.path().join("default/shared/paged"), 1 << 20).unwrap();
        for n in 0..count {
            let id = BlockId::new(
                ObjectId::new(Backend::S3, "bucket", format!("object/{n}")),
                0,
                cfg.block_size,
                Version::new("v1"),
            );
            let block_dir = paged.dir_for(&id);
            std::fs::create_dir_all(&block_dir).unwrap();
            let meta = talon_core::BlockMeta {
                id,
                form: talon_core::BlockForm::Paged {
                    page_size: 1 << 20,
                    present: talon_core::PresentBitmap::new(256),
                },
                len: 256 << 20,
            };
            std::fs::write(
                block_dir.join("block.meta"),
                serde_json::to_vec(&meta).unwrap(),
            )
            .unwrap();
            // Sparse payload keeps the metadata workload realistic without
            // allocating count MiB of test data. Index allocation remains exact.
            let page = std::fs::File::create(block_dir.join("0.page")).unwrap();
            page.set_len(1 << 20).unwrap();
        }
        eprintln!("fixture blocks={count} entries={} ready", count * 3);
        let startup_only = std::env::var("TALON_RECOVERY_BENCH_PHASE").as_deref() == Ok("startup");
        let cases: &[usize] = if startup_only {
            &[]
        } else {
            &[0, 1, 2, 4, 8, 16, 16, 8, 4, 2, 1, 0]
        };
        for &workers in cases {
            let index = BlockIndex::new();
            let started = Instant::now();
            if workers > 0 {
                paged.restore_index_with_workers(&index, workers).unwrap();
            } else {
                for entry in paged.scan_allocated().unwrap() {
                    index.commit_stored(entry);
                }
            }
            let elapsed = started.elapsed();
            assert_eq!(index.len(), count);
            eprintln!("index workers={workers} blocks={count} elapsed={elapsed:?}");
        }
        let started = Instant::now();
        let worker = open(dir.path(), &cfg, Arc::default());
        let recovery = started.elapsed();
        assert_eq!(worker.index.len(), count);
        eprintln!("startup blocks={count} recovery={recovery:?}");
        if startup_only {
            return;
        }
        let started = Instant::now();
        for namespace in worker.namespace_runtimes() {
            namespace.recover_page_file_cleanup().await;
        }
        eprintln!(
            "startup blocks={count} deferred_cleanup={:?}",
            started.elapsed()
        );
    }
    async fn read(worker: &WorkerRuntime) {
        worker
            .serve_versioned(&request(), &Version::new("v1"), 64)
            .await
            .unwrap();
    }

    fn scope(digit: char) -> talon_core::backend::AccessScope {
        format!("v1-{}", digit.to_string().repeat(64))
            .parse()
            .unwrap()
    }

    #[derive(Default)]
    struct CredentialHttp {
        exchanges: AtomicUsize,
        gets: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl talon_backend::HttpClient for CredentialHttp {
        async fn execute(
            &self,
            request: talon_backend::HttpRequest,
        ) -> Result<talon_backend::HttpResponse, String> {
            use talon_backend::http::Method;
            if request.method == Method::Post {
                self.exchanges.fetch_add(1, Ordering::SeqCst);
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                let external_id = body["externalId"].as_str().unwrap();
                return Ok(talon_backend::HttpResponse {
                    status: if external_id == "rejected" { 403 } else { 200 },
                    headers: vec![],
                    body: Bytes::from(
                        serde_json::json!({
                            "success": true,
                            "credentials": {
                                "tempAk": external_id, "tempSk": "test-secret",
                                "sessionToken": "test-token", "expiredAt": "2099-01-01T00:00:00Z"
                            }
                        })
                        .to_string(),
                    ),
                });
            }
            let mut body = Bytes::new();
            if request.method == Method::Get {
                self.gets.fetch_add(1, Ordering::SeqCst);
                let (start, end) = request
                    .header("range")
                    .unwrap()
                    .strip_prefix("bytes=")
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let len = end.parse::<usize>().unwrap() - start.parse::<usize>().unwrap() + 1;
                let value = if request
                    .header("authorization")
                    .unwrap()
                    .contains("Credential=a/")
                {
                    42
                } else {
                    84
                };
                body = Bytes::from(vec![value; len]);
            }
            Ok(talon_backend::HttpResponse {
                status: if request.method == Method::Get {
                    206
                } else {
                    200
                },
                headers: vec![
                    ("etag".into(), "\"v1\"".into()),
                    ("content-length".into(), "64".into()),
                ],
                body,
            })
        }
    }

    fn open_broker(root: &Path, config: &WorkerConfig, http: Arc<CredentialHttp>) -> Arc<Worker> {
        let resolver = talon_backend::DefaultBackendResolver::new(
            Backend::S3,
            http.clone(),
            http,
            Arc::new(talon_backend::NoopObserver),
        )
        .with_legacy_backend(Arc::new(Origin::default()));
        Arc::new(
            Worker::open_namespaces(
                config,
                Arc::new(CacheRootLock::acquire(root).unwrap()),
                Arc::new(talon_backend::BackendRouter::new(
                    Backend::S3,
                    Arc::new(resolver),
                )),
                WorkerMetrics::new(config.capacity_bytes),
            )
            .unwrap(),
        )
    }

    fn broker_config(external_id: &str) -> talon_core::BrokerConfig {
        talon_core::BrokerConfig {
            origin: Some(talon_core::OriginOptions {
                endpoint: Some("s3.us-east-1.amazonaws.com".into()),
                region: Some("us-east-1".into()),
                ..Default::default()
            }),
            url: "https://broker.example/credentials".into(),
            request: serde_json::json!({
                "csp": "aws", "bucket": "bucket", "region": "us-east-1",
                "roleArn": "arn:aws:iam::123456789012:role/shared",
                "externalId": external_id
            }),
        }
    }

    async fn select_broker(
        worker: &Worker,
        external_id: &str,
        mut frame: Vec<u8>,
    ) -> Result<Arc<WorkerRuntime>, talon_transport::DataPlaneError> {
        let broker = broker_config(external_id);
        talon_transport::envelope::encode_credential_broker(&mut frame, &broker).unwrap();
        let header = talon_transport::FrameHeader::decode(&frame).unwrap();
        worker
            .for_request(&header, &frame[talon_transport::HEADER_LEN..])
            .await
    }

    #[tokio::test]
    async fn request_external_ids_isolate_same_bucket_cache_and_survive_restart() {
        use talon_transport::{codec, data, ControlMessage};
        for paged in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config();
            cfg.l1_capacity_bytes = 8;
            cfg.l1_page_size_bytes = 4;
            if !paged {
                cfg.l2_page_size_bytes = 0;
            }
            let http = Arc::new(CredentialHttp::default());
            let root = open_broker(dir.path(), &cfg, http.clone());
            let frame = data::encode_request(0, &request()).unwrap();
            let header = talon_transport::FrameHeader::decode(&frame).unwrap();
            let shared = root
                .for_request(&header, &frame[talon_transport::HEADER_LEN..])
                .await
                .unwrap();
            assert!(Arc::ptr_eq(root.default_runtime(), &shared));
            assert!(Arc::ptr_eq(
                &shared,
                &root.for_namespace(&NamespaceId::default()).await.unwrap(),
            ));
            assert_eq!(shared.paged_page_size(), paged.then_some(4));
            let a = select_broker(&root, "a", data::encode_request(1, &request()).unwrap())
                .await
                .unwrap();
            assert!(!Arc::ptr_eq(&shared, &a));
            assert_eq!(a.paged_page_size(), shared.paged_page_size());
            assert!(root
                .namespace_runtimes()
                .iter()
                .any(|runtime| Arc::ptr_eq(runtime, &a)));
            drop(shared);
            assert_eq!(
                match a.serve(&request()).await.unwrap() {
                    ServeOutcome::Bytes(bytes) => bytes.to_vec(),
                    _ => panic!("first request must fetch bytes"),
                },
                [42; 4]
            );
            let cached = CachedRangeRequest {
                object: request().object,
                version: Version::new("v1"),
                offset: 0,
                len: 4,
            };
            let b = select_broker(&root, "b", data::encode_cached_request(2, &cached).unwrap())
                .await
                .unwrap();
            assert!(b.serve_cached(&cached).await.is_err());
            assert!(
                root.serve_cached(&cached).await.is_err(),
                "static cache is separate"
            );
            assert_eq!(
                http.gets.load(Ordering::SeqCst),
                1,
                "cache-only B never fetches A's object"
            );
            assert!(
                b.cached_version(&request().object).is_none(),
                "B cannot reuse A's version lookup"
            );
            let load = select_broker(
                &root,
                "b",
                codec::encode(
                    3,
                    &ControlMessage::LoadBlock {
                        block: block(16),
                        len: 16,
                    },
                )
                .unwrap(),
            )
            .await
            .unwrap();
            assert!(Arc::ptr_eq(&b, &load));
            load.load_block(&block(16), 16).await.unwrap();
            assert_eq!(b.serve_cached(&cached).await.unwrap().to_vec(), [84; 4]);
            assert_eq!(a.serve_cached(&cached).await.unwrap().to_vec(), [42; 4]);
            assert_ne!(a.cache_identity, b.cache_identity);
            assert_eq!(a.namespace(), &NamespaceId::default());
            assert_eq!(http.exchanges.load(Ordering::SeqCst), 2);
            assert!(select_broker(
                &root,
                "rejected",
                data::encode_cached_request(4, &cached).unwrap()
            )
            .await
            .is_err());
            assert_eq!(
                root.namespace_runtimes().len(),
                3,
                "failed Broker must not create a cache scope"
            );
            let mut other = block(16);
            other.object.bucket = "other".into();
            let batch = codec::encode(
                5,
                &ControlMessage::BatchLoad {
                    blocks: vec![
                        talon_transport::LoadBlockRequest {
                            block: block(16),
                            len: 16,
                        },
                        talon_transport::LoadBlockRequest {
                            block: other,
                            len: 16,
                        },
                    ],
                },
            )
            .unwrap();
            assert!(select_broker(&root, "new", batch).await.is_err());
            // Two successful acquisitions plus four rejected acquisition attempts.
            assert_eq!(
                http.exchanges.load(Ordering::SeqCst),
                6,
                "cross-bucket batch rejects before binding"
            );
            let gets = http.gets.load(Ordering::SeqCst);
            drop(a);
            drop(b);
            drop(load);
            drop(root);

            let restarted = open_broker(dir.path(), &cfg, http.clone());
            assert_eq!(
                http.exchanges.load(Ordering::SeqCst),
                6,
                "restart does not resolve credentials"
            );
            assert_eq!(restarted.namespace_runtimes().len(), 3);
            let b = select_broker(
                &restarted,
                "b",
                data::encode_cached_request(6, &cached).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(b.serve_cached(&cached).await.unwrap().to_vec(), [84; 4]);
            assert_eq!(http.gets.load(Ordering::SeqCst), gets);
        }
    }

    async fn check_broker_rejection_replies(use_uring: bool) {
        use talon_transport::{codec, data, ControlMessage, DataErrorCode, Flags, HEADER_LEN};
        use tokio::io::AsyncWriteExt;
        use tracing::instrument::WithSubscriber;

        let requests = [
            Some(ControlMessage::StatObject {
                object: request().object,
            }),
            Some(ControlMessage::ListObjects {
                prefix: "s3/bucket/".into(),
            }),
            Some(ControlMessage::LoadBlock {
                block: block(16),
                len: 16,
            }),
            Some(ControlMessage::BatchLoad {
                blocks: vec![talon_transport::LoadBlockRequest {
                    block: block(16),
                    len: 16,
                }],
            }),
            None,
        ];
        let request_count = requests.len();
        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let worker = open_broker(dir.path(), &cfg, Arc::new(CredentialHttp::default()));
        let obs = Arc::new(
            crate::WorkerObservability::new(
                "test".into(),
                talon_core::NodeInfo {
                    id: talon_core::NodeId::new("worker"),
                    address: "127.0.0.1:0".into(),
                    role: talon_core::NodeRole::Worker,
                },
                "127.0.0.1:0".into(),
                cfg.capacity_bytes,
                worker.index.clone(),
                worker.inflight.clone(),
            )
            .unwrap(),
        );
        obs.readiness().set_backend_ready(true);
        obs.readiness().set_store_ready(true);
        obs.readiness().set_control_registered(true);
        let metrics = obs.metrics().clone();
        let logs = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing::Dispatch::new(
            tracing_subscriber::fmt()
                .with_writer(Arc::new(logs.reopen().unwrap()))
                .with_max_level(tracing::Level::INFO)
                .with_ansi(false)
                .finish(),
        );
        let (ready, address) = tokio::sync::oneshot::channel();
        let server = if use_uring {
            #[cfg(target_os = "linux")]
            {
                let handle = tokio::runtime::Handle::current();
                tokio::task::spawn_blocking(move || {
                    let _entered = handle.enter();
                    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                        .with_iowq_max_workers(1, 1)
                        .enable_timer()
                        .build()
                        .unwrap()
                        .block_on(async {
                            let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
                            ready.send(listener.local_addr().unwrap()).unwrap();
                            for _ in 0..request_count {
                                let (stream, _) = listener.accept().await.unwrap();
                                crate::uring_conn::handle_conn(stream, worker.clone(), obs.clone())
                                    .with_subscriber(subscriber.clone())
                                    .await
                                    .unwrap();
                            }
                        });
                })
            }
            #[cfg(not(target_os = "linux"))]
            unreachable!("io_uring requires Linux")
        } else {
            tokio::spawn(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                ready.send(listener.local_addr().unwrap()).unwrap();
                for _ in 0..request_count {
                    let (stream, _) = listener.accept().await.unwrap();
                    crate::tokio_conn::handle_conn(stream, worker.clone(), obs.clone())
                        .with_subscriber(subscriber.clone())
                        .await
                        .unwrap();
                }
            })
        };
        let address = address.await.unwrap();
        let mut replies = Vec::new();
        for (index, message) in requests.iter().enumerate() {
            let request_id = 17 + index as u32;
            let mut frame = match message {
                Some(message) => codec::encode(request_id, message).unwrap(),
                None => data::encode_request(request_id, &request()).unwrap(),
            };
            talon_transport::envelope::encode_credential_broker(
                &mut frame,
                &broker_config("rejected"),
            )
            .unwrap();
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream.write_all(&frame).await.unwrap();
            replies.push(
                talon_transport::read_frame(&mut stream, std::time::Duration::from_secs(5))
                    .await
                    .unwrap(),
            );
        }
        server.await.unwrap();

        let logs = std::fs::read_to_string(logs.path()).unwrap();
        assert!(metrics.render().contains(&format!(
            "talon_worker_request_errors_total {request_count}\n"
        )));
        let operations = [
            "StatObject",
            "ListObjects",
            "LoadBlock",
            "BatchLoad",
            "GetRange",
        ];
        for (index, (header, body)) in replies.into_iter().enumerate() {
            assert_eq!(header.request_id, 17 + index as u32);
            let request_id = format!("req={:08x}", header.request_id);
            let operation = format!("operation={}", operations[index]);
            let mut warnings = logs
                .lines()
                .filter(|line| line.contains("WARN") && line.contains(&request_id));
            let warning = warnings
                .next()
                .unwrap_or_else(|| panic!("missing {request_id}: {logs}"));
            assert!(
                warnings.next().is_none(),
                "duplicate warning for {request_id}: {logs}"
            );
            assert!(
                warning.contains(&operation) && warning.contains("broker returned HTTP status 403"),
                "{warning}"
            );
            assert_eq!(header.version, 4);
            let diagnostic = if requests[index].is_some() {
                assert_eq!(header.msg_type, talon_transport::MsgType::Control);
                assert!(!header.flags.contains(Flags::ERROR));
                let mut frame = Vec::with_capacity(HEADER_LEN + body.len());
                frame.extend_from_slice(&header.encode());
                frame.extend_from_slice(&body);
                match codec::decode(&frame).unwrap().1 {
                    ControlMessage::ControlFailure { code, message } if index < 2 => {
                        assert_eq!(code, DataErrorCode::Origin);
                        message
                    }
                    ControlMessage::Ack { ok: false, detail } if index >= 2 => detail.unwrap(),
                    reply => panic!("unexpected rejection for {:?}: {reply:?}", requests[index]),
                }
            } else {
                assert_eq!(header.msg_type, talon_transport::MsgType::GetRange);
                assert!(header.flags.contains(Flags::ERROR));
                let error = data::decode_error_payload(&body);
                assert_eq!(error.code, DataErrorCode::Origin);
                error.message
            };
            assert!(
                diagnostic.contains("broker returned HTTP status 403"),
                "lost broker diagnostic: {diagnostic}"
            );
        }
    }

    #[tokio::test]
    async fn tokio_broker_rejections_preserve_reply_type_and_diagnostic() {
        check_broker_rejection_replies(false).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn uring_broker_rejections_preserve_reply_type_and_diagnostic() {
        check_broker_rejection_replies(true).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_uring_binds_cold_v4_credentials_before_cache_access() {
        use talon_transport::{data, Flags, FrameHeader, HEADER_LEN};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config();
        cfg.l2_page_size_bytes = 0;
        let http = Arc::new(CredentialHttp::default());
        let worker = open_broker(dir.path(), &cfg, http.clone());
        let obs = Arc::new(
            crate::WorkerObservability::new(
                "test".into(),
                talon_core::NodeInfo {
                    id: talon_core::NodeId::new("worker"),
                    address: "127.0.0.1:0".into(),
                    role: talon_core::NodeRole::Worker,
                },
                "127.0.0.1:0".into(),
                cfg.capacity_bytes,
                worker.index.clone(),
                worker.inflight.clone(),
            )
            .unwrap(),
        );
        obs.readiness().set_backend_ready(true);
        obs.readiness().set_store_ready(true);
        obs.readiness().set_control_registered(true);
        let handle = tokio::runtime::Handle::current();
        let (ready, address) = tokio::sync::oneshot::channel();
        let server = std::thread::spawn(move || {
            // Production ring threads enter the worker's Tokio handle so a
            // cold Broker exchange can spawn credential initialization there.
            let _entered = handle.enter();
            monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                .with_iowq_max_workers(1, 1)
                .enable_timer()
                .build()
                .unwrap()
                .block_on(async {
                    let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
                    ready.send(listener.local_addr().unwrap()).unwrap();
                    let (stream, _) = listener.accept().await.unwrap();
                    crate::uring_conn::handle_conn(stream, worker, obs)
                        .await
                        .unwrap();
                });
        });
        let mut stream = tokio::net::TcpStream::connect(address.await.unwrap())
            .await
            .unwrap();
        let cached = CachedRangeRequest {
            object: request().object,
            version: Version::new("v1"),
            offset: 0,
            len: 4,
        };
        for (id, cached_only, expected) in [
            ("a", true, None),
            ("a", false, Some(vec![42; 4])),
            ("b", true, None),
            ("b", false, Some(vec![84; 4])),
            ("a", true, Some(vec![42; 4])),
        ] {
            let mut frame = if cached_only {
                data::encode_cached_request(1, &cached).unwrap()
            } else {
                data::encode_request(1, &request()).unwrap()
            };
            talon_transport::envelope::encode_credential_broker(&mut frame, &broker_config(id))
                .unwrap();
            stream.write_all(&frame).await.unwrap();
            let mut header = [0; HEADER_LEN];
            stream.read_exact(&mut header).await.unwrap();
            let header = FrameHeader::decode(&header).unwrap();
            let mut body = vec![0; header.length as usize];
            stream.read_exact(&mut body).await.unwrap();
            assert_eq!(header.version, 4);
            if let Some(expected) = expected {
                assert!(!header.flags.contains(Flags::ERROR));
                assert_eq!(body, expected);
            } else {
                assert!(header.flags.contains(Flags::ERROR));
                assert_eq!(
                    data::decode_error_payload(&body).code,
                    talon_transport::DataErrorCode::CacheMiss
                );
            }
        }
        assert_eq!(http.exchanges.load(Ordering::SeqCst), 2);
        assert_eq!(http.gets.load(Ordering::SeqCst), 2);
        drop(stream);
        tokio::task::spawn_blocking(move || server.join().unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn credential_scopes_isolate_admissions_load_versions_and_l1() {
        for paged in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config();
            cfg.l1_capacity_bytes = 8;
            cfg.l1_page_size_bytes = 4;
            if !paged {
                cfg.l2_page_size_bytes = 0;
            }
            let root = open(dir.path(), &cfg, Arc::default());
            let registry = root.registry().unwrap();
            let namespace = NamespaceId::named("analytics");
            let a = registry
                .resolve(&namespace, Some(scope('a')), Arc::new(Origin::default()))
                .await
                .unwrap();
            let b = registry
                .resolve(&namespace, Some(scope('b')), Arc::new(Origin::default()))
                .await
                .unwrap();
            let cached = CachedRangeRequest {
                object: request().object,
                version: Version::new("v1"),
                offset: 0,
                len: 4,
            };
            a.admit_cached_block(
                &CachedBlockPutRequest {
                    block: block(16),
                    object_len: 64,
                    body_len: 16,
                },
                Bytes::from_static(&[42; 16]),
            )
            .await
            .unwrap();
            assert_eq!(a.serve_cached(&cached).await.unwrap().to_vec(), [42; 4]);
            assert!(b.serve_cached(&cached).await.is_err());
            assert!(root.serve_cached(&cached).await.is_err());
            a.stat_object(&request().object).await.unwrap();
            assert!(a.cached_version(&request().object).is_some());
            assert!(b.cached_version(&request().object).is_none());
            b.load_block(&block(16), 16).await.unwrap();
            assert_eq!(
                b.serve_cached(&cached).await.unwrap().to_vec(),
                [0, 1, 2, 3]
            );
            assert_eq!(a.serve_cached(&cached).await.unwrap().to_vec(), [42; 4]);
            assert_eq!(a.namespace(), &namespace);
            assert_eq!(b.namespace(), &namespace);
            assert!(Arc::ptr_eq(&a.dynamic_settings, &b.dynamic_settings));
            assert!(Arc::ptr_eq(&a.rate_limiter, &b.rate_limiter));
            assert!(Arc::ptr_eq(&a.load_slots, &b.load_slots));
            assert!(Arc::ptr_eq(&a.load_bytes, &b.load_bytes));
            assert!(registry.l1_budget.residency().1 <= 8);
            assert_eq!(
                a.page_gc_metrics.tti_seconds.get(),
                b.page_gc_metrics.tti_seconds.get()
            );
            b.page_gc_metrics.dirty_blocks.set(3.0);
            a.page_gc_metrics.dirty_blocks.set(7.0);
            assert_eq!(b.page_gc_metrics.dirty_blocks.get(), 3.0);
        }
    }

    #[tokio::test]
    async fn recovered_scope_waits_for_binding_and_local_eviction_remains_available() {
        for paged in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config();
            if !paged {
                cfg.l2_page_size_bytes = 0;
            }
            let root = open(dir.path(), &cfg, Arc::default());
            let namespace = NamespaceId::named("dynamic-only");
            let scoped = root
                .registry()
                .unwrap()
                .resolve(&namespace, Some(scope('a')), Arc::new(Origin::default()))
                .await
                .unwrap();
            read(&scoped).await;
            drop(scoped);
            drop(root);

            let restarted = open(dir.path(), &cfg, Arc::default());
            let registry = restarted.registry().unwrap();
            let recovered = registry
                .snapshot()
                .into_iter()
                .find(|worker| worker.namespace() == &namespace)
                .unwrap();
            assert!(recovered.backend.get().is_none());
            assert!(crate::runtime::background::stale_gc::tests::collector()
                .run_slice(&recovered)
                .await
                .is_none());
            assert!(recovered
                .serve_versioned(&request(), &Version::new("v1"), 64)
                .await
                .is_err());
            let origin = Arc::new(Origin::default());
            let rebound = registry
                .resolve(&namespace, Some(scope('a')), origin.clone())
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&recovered, &rebound));
            read(&rebound).await;
            assert_eq!(
                origin.reads.load(Ordering::SeqCst),
                0,
                "rebinding reuses only this scope's persisted bytes"
            );
            rebound.evict_to_target(0).await;
            assert_eq!(rebound.resident_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn canceled_scope_initializer_is_published_once() {
        let dir = tempfile::tempdir().unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        let registry = root.registry().unwrap();
        let guard = registry.initialize.lock().await;
        let pending = registry.clone();
        let task = tokio::spawn(async move {
            pending
                .resolve(
                    &NamespaceId::default(),
                    Some(scope('a')),
                    Arc::new(Origin::default()),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while registry.initializers.active_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        task.abort();
        let _ = task.await;
        drop(guard);
        root.drain_namespace_initializers().await;
        let a = registry
            .resolve(
                &NamespaceId::default(),
                Some(scope('a')),
                Arc::new(Origin::default()),
            )
            .await
            .unwrap();
        let b = registry
            .resolve(
                &NamespaceId::default(),
                Some(scope('a')),
                Arc::new(Origin::default()),
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(root.namespace_runtimes().len(), 2);
    }

    #[tokio::test]
    async fn concurrent_scopes_do_not_coalesce_origin_fills() {
        for paged in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config();
            if !paged {
                cfg.l2_page_size_bytes = 0;
            }
            let root = open(dir.path(), &cfg, Arc::default());
            let registry = root.registry().unwrap();
            let origin = Arc::new(Origin::default());
            let a = registry
                .resolve(&NamespaceId::default(), Some(scope('a')), origin.clone())
                .await
                .unwrap();
            let b = registry
                .resolve(&NamespaceId::default(), Some(scope('b')), origin.clone())
                .await
                .unwrap();
            tokio::join!(read(&a), read(&b));
            assert_eq!(origin.reads.load(Ordering::SeqCst), 2);
            assert_eq!(a.resident_bytes(), b.resident_bytes());
        }
    }

    #[tokio::test]
    async fn credential_scopes_consume_the_existing_total_runtime_limit() {
        let dir = tempfile::tempdir().unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        let registry = root.registry().unwrap();
        // Populate only registry bookkeeping to exercise the boundary without
        // allocating thousands of independent disk stores in a unit test.
        let existing = registry.snapshot().pop().unwrap();
        {
            let mut workers = registry.workers.write().unwrap();
            for n in 0..MAX_CACHE_RUNTIMES - 1 {
                workers.insert(
                    CacheIdentity::new(
                        &NamespaceId::default(),
                        Some(format!("v1-{n:064x}").parse().unwrap()),
                    ),
                    existing.clone(),
                );
            }
        }
        assert!(registry
            .resolve(
                &NamespaceId::default(),
                Some(scope('f')),
                Arc::new(Origin::default())
            )
            .await
            .is_err());
        assert!(root
            .for_namespace(&NamespaceId::named("overflow"))
            .await
            .is_err());
        assert!(!dir.path().join("default/scopes").exists());
        assert!(!dir.path().join("overflow").exists());
    }

    #[tokio::test]
    async fn restart_accounts_for_persisted_credential_scopes_without_requests() {
        for paged in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config();
            if !paged {
                cfg.l2_page_size_bytes = 0;
            }
            drop(open(dir.path(), &cfg, Arc::default()));
            let scope = dir
                .path()
                .join("default/scopes")
                .join(format!("v1-{}", "a".repeat(64)));
            std::fs::create_dir_all(&scope).unwrap();
            cache_routing::open_small_store(
                &scope,
                crate::small_store::SmallStoreOptions {
                    threshold: cfg.small_object_threshold_bytes,
                    segment_size: cfg.small_object_segment_bytes,
                    capacity: cfg.capacity_bytes,
                    compact: false,
                },
                None,
                None,
                None,
            )
            .unwrap();
            let service = crate::store::catalog::service(Arc::new(
                CacheRootLock::acquire(dir.path()).unwrap(),
            ))
            .unwrap();
            let catalog = crate::store::catalog::Catalog::with_service(
                &service,
                &scope,
                crate::store::catalog::transaction_budget(),
                None,
            )
            .unwrap();
            drop(service);
            let whole = WholeBlockStore::open_with_catalog(
                &scope,
                Arc::new(crate::fs::fd_cache::FdCache::new(
                    cfg.whole_fd_cache_capacity,
                )),
                catalog.clone(),
            )
            .unwrap();
            if paged {
                let path = catalog.store_path(&scope.join("paged")).unwrap();
                catalog.register(&path, 4).unwrap();
                let store = Arc::new(
                    PagedBlockStore::open(scope.join("paged"), 4)
                        .unwrap()
                        .with_catalog(catalog.clone(), path),
                );
                store
                    .commit_page(&block(16), PageIndex(0), 16, Bytes::from_static(b"data"))
                    .await
                    .unwrap();
            } else {
                whole
                    .put(&block(16), Bytes::from_static(b"data"))
                    .await
                    .unwrap();
            }
            drop(whole);
            drop(catalog);
            let restarted = open(dir.path(), &cfg, Arc::default());
            let runtimes = restarted.namespace_runtimes();
            assert_eq!(runtimes.len(), 2, "idle scopes must be recovered");
            assert_eq!(
                runtimes
                    .iter()
                    .map(|worker| worker.resident_bytes())
                    .sum::<u64>(),
                disk_unit()
            );
        }
    }

    #[tokio::test]
    async fn allocated_residency_survives_replacement_recovery_and_namespace_aggregation() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let body = Bytes::from_static(b"short-tail-13");
        let id = block(16);
        let root = open(dir.path(), &cfg, Arc::default());
        let whole = root
            .for_namespace(&NamespaceId::named("whole"))
            .await
            .unwrap();
        let paged = root
            .for_namespace(&NamespaceId::named("paged"))
            .await
            .unwrap();
        let mut expected_whole = 0;
        let mut expected_paged = 0;
        for _ in 0..2 {
            whole.commit_cached_block(&id, body.clone()).await.unwrap();
            let handle = whole.store.get_block(&id).await.unwrap();
            expected_whole = std::fs::File::from(handle.fd.try_clone().unwrap())
                .metadata()
                .unwrap()
                .blocks()
                * 512;
            expected_paged = 0;
            for (page, chunk) in body.chunks(4).enumerate() {
                paged
                    .commit_fetched_page(
                        &id,
                        PageIndex(page as u32),
                        body.len() as u64,
                        Bytes::copy_from_slice(chunk),
                    )
                    .await
                    .unwrap();
                let path = paged
                    .paged
                    .as_ref()
                    .unwrap()
                    .catalog_dir_for(&id)
                    .unwrap()
                    .join(format!("{page}.page"));
                expected_paged += std::fs::metadata(path).unwrap().blocks() * 512;
            }
            assert_eq!(whole.resident_bytes(), expected_whole);
            assert_eq!(paged.resident_bytes(), expected_paged);
            assert_eq!(whole.lru.total_bytes(), expected_whole);
            assert_eq!(paged.lru.total_bytes(), expected_paged);
            assert_eq!(whole.index.get(&id).unwrap().len, body.len() as u64);
            assert_eq!(paged.index.get(&id).unwrap().len, body.len() as u64);
        }
        let obs = crate::WorkerObservability::new(
            "test".into(),
            talon_core::NodeInfo {
                id: talon_core::NodeId::new("worker"),
                address: "127.0.0.1:0".into(),
                role: talon_core::NodeRole::Worker,
            },
            "127.0.0.1:0".into(),
            cfg.capacity_bytes,
            root.index.clone(),
            root.inflight.clone(),
        )
        .unwrap();
        obs.attach_namespace_runtime(&root);
        let total = expected_whole + expected_paged;
        assert_eq!(obs.status().metrics.resident_bytes, total);
        assert!(obs
            .metrics()
            .render()
            .contains(&format!("talon_worker_resident_bytes {total}\n")));
        drop((obs, whole, paged, root));
        let root = open(dir.path(), &cfg, Arc::default());
        let whole = root
            .for_namespace(&NamespaceId::named("whole"))
            .await
            .unwrap();
        let paged = root
            .for_namespace(&NamespaceId::named("paged"))
            .await
            .unwrap();
        assert_eq!(whole.resident_bytes(), expected_whole);
        assert_eq!(paged.resident_bytes(), expected_paged);
        assert_eq!(whole.lru.total_bytes(), expected_whole);
        assert_eq!(paged.lru.total_bytes(), expected_paged);
        let tail = paged
            .paged
            .as_ref()
            .unwrap()
            .catalog_dir_for(&id)
            .unwrap()
            .join("3.page");
        let tail_bytes = std::fs::metadata(tail).unwrap().blocks() * 512;
        whole.unlink_units(whole.lru.block_candidates(&id), 2).await;
        paged.unlink_units(paged.lru.block_candidates(&id), 2).await;
        assert!(
            tail_bytes > 1,
            "short tail still allocates a filesystem block"
        );
        assert_eq!(whole.resident_bytes(), 0);
        assert_eq!(paged.resident_bytes(), 0);
        assert_eq!(whole.lru.total_bytes(), 0);
        assert_eq!(paged.lru.total_bytes(), 0);
    }

    #[tokio::test]
    async fn maintenance_gauges_preserve_each_namespaces_policy_and_checkpoint_failure() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config();
        cfg.page_tti_hours = 1;
        cfg.namespaces.insert(
            "disabled".into(),
            NamespaceCacheConfig {
                page_tti_hours: Some(0),
                page_access_checkpoint_interval_minutes: Some(2),
                ..Default::default()
            },
        );
        let root = open(dir.path(), &cfg, Arc::default());
        let a = root.for_namespace(&NamespaceId::named("a")).await.unwrap();
        let z = root.for_namespace(&NamespaceId::named("z")).await.unwrap();
        let disabled = root
            .for_namespace(&NamespaceId::named("disabled"))
            .await
            .unwrap();
        assert_eq!(a.page_gc_metrics.tti_seconds.get(), 3600.0);
        assert_eq!(disabled.page_gc_metrics.tti_seconds.get(), 0.0);
        assert_eq!(a.page_gc_metrics.checkpoint_interval.get(), 60.0);
        assert_eq!(disabled.page_gc_metrics.checkpoint_interval.get(), 120.0);

        a.page_clock.set(10_000);
        read(&a).await;
        let pages = a
            .paged
            .as_ref()
            .unwrap()
            .catalog_dir_for(&block(16))
            .unwrap();
        // A directory at the publication path makes the checkpoint rename fail.
        let checkpoint = pages.parent().unwrap().join("access.shard");
        std::fs::create_dir(&checkpoint).unwrap();
        a.page_clock.set(210_000);
        assert_eq!(a.checkpoint_access_times().await.failures, 1);
        assert_eq!(z.checkpoint_access_times().await.failures, 0);
        assert_eq!(a.page_gc_metrics.dirty_blocks.get(), 1.0);
        assert_eq!(a.page_gc_metrics.dirty_age.get(), 200.0);
        assert_eq!(z.page_gc_metrics.dirty_blocks.get(), 0.0);
        let rendered = root.metrics.render();
        assert!(
            rendered.contains("talon_worker_page_access_dirty_blocks{namespace=\"a\"} 1\n"),
            "{rendered}"
        );
        assert!(
            rendered.contains("talon_worker_page_access_dirty_blocks{namespace=\"z\"} 0\n"),
            "{rendered}"
        );
        std::fs::remove_dir(checkpoint).unwrap();
        assert_eq!(a.checkpoint_access_times().await.failures, 0);
        assert_eq!(a.page_gc_metrics.dirty_blocks.get(), 0.0);
    }

    #[tokio::test]
    async fn l1_metrics_refresh_does_not_wait_for_namespace_registry() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config();
        cfg.l1_capacity_bytes = 8;
        cfg.l1_page_size_bytes = 4;
        let root = open(dir.path(), &cfg, Arc::default());
        let a = root.for_namespace(&NamespaceId::named("a")).await.unwrap();
        read(&a).await;
        let registry = root.registry().unwrap();
        let guard = registry.workers.write().unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            a.refresh_l1_metrics();
            send.send(()).unwrap();
        });
        let result = receive.recv_timeout(Duration::from_secs(2));
        drop(guard);
        thread.join().unwrap();
        result.expect("L1 accounting must not scan the namespace registry");
        assert!(root
            .metrics
            .render()
            .contains("talon_worker_l1_resident_bytes 4\n"));
    }

    #[tokio::test]
    async fn namespace_runtime_reads_populate_shared_descriptor_caches() {
        for capacity in [None, Some(0), Some(1)] {
            for paged in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let mut config = config();
                if !paged {
                    config.l2_page_size_bytes = 0;
                }
                if let Some(capacity) = capacity {
                    config.whole_fd_cache_capacity = capacity;
                    config.page_fd_cache_capacity = capacity;
                }
                let root = open(dir.path(), &config, Arc::default());
                for name in ["a", "b", "c"] {
                    let namespace = root.for_namespace(&NamespaceId::named(name)).await.unwrap();
                    read(&namespace).await;
                    // Repeat a warm read, including when descriptor caching is disabled.
                    read(&namespace).await;
                }
                let registry = root.registry().unwrap();
                let expected = capacity.unwrap_or(3);
                assert_eq!(registry.whole_fds.len(), if paged { 0 } else { expected });
                assert_eq!(registry.page_fds.len(), if paged { expected } else { 0 });
            }
        }
    }

    #[tokio::test]
    async fn new_namespace_stat_preserves_existing_l1_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        config.l1_capacity_bytes = 8;
        config.l1_page_size_bytes = 4;
        let root = open(dir.path(), &config, Arc::default());
        let a = root.for_namespace(&NamespaceId::named("a")).await.unwrap();
        read(&a).await;
        let check = || {
            assert_eq!(a.l1_resident_bytes(), 4);
            let metrics = root.metrics.render();
            assert!(metrics.contains("talon_worker_l1_pages 1\n"), "{metrics}");
            assert!(
                metrics.contains("talon_worker_l1_resident_bytes 4\n"),
                "{metrics}"
            );
        };
        check();
        let b = root.for_namespace(&NamespaceId::named("b")).await.unwrap();
        b.stat_object(&request().object).await.unwrap();
        check();
        read(&a).await;
        check();
    }

    #[tokio::test]
    async fn reserved_namespaces_fail_request_validation_before_opening_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        for name in ["worker_identity", ".worker.lock"] {
            let frame = talon_transport::data::encode_namespace_request(
                1,
                &talon_transport::data::NamespaceScopedRange {
                    namespace: NamespaceId::named(name),
                    request: request(),
                },
            )
            .unwrap();
            let header = talon_transport::FrameHeader::decode(&frame).unwrap();
            let result = root
                .for_request(&header, &frame[talon_transport::HEADER_LEN..])
                .await;
            assert!(matches!(
                result,
                Err(talon_transport::DataPlaneError {
                    code: talon_transport::DataErrorCode::InvalidRequest,
                    ..
                })
            ));
        }
        assert_eq!(root.namespace_runtimes().len(), 1);
    }

    #[tokio::test]
    async fn namespaces_share_block_hash_but_never_files_indices_or_inflight_fills() {
        for paged in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let origin = Arc::new(Origin::default());
            let mut config = config();
            if !paged {
                config.l2_page_size_bytes = 0;
            }
            let root = open(dir.path(), &config, origin.clone());
            let (ta, tb) = (NamespaceId::named("a"), NamespaceId::named("b"));
            let (a, b) = tokio::join!(root.for_namespace(&ta), root.for_namespace(&tb));
            let (a, b) = (a.unwrap(), b.unwrap());
            tokio::join!(read(&a), read(&b));
            assert_eq!(origin.reads.load(Ordering::SeqCst), 2);
            assert!(!Arc::ptr_eq(&a.index, &b.index));
            assert!(!Arc::ptr_eq(&a.inflight, &b.inflight));
            assert_eq!(a.block_count(), 1);
            assert_eq!(b.block_count(), 1);
            if paged {
                let ap = a
                    .paged
                    .as_ref()
                    .unwrap()
                    .catalog_dir_for(&block(16))
                    .unwrap();
                let bp = b
                    .paged
                    .as_ref()
                    .unwrap()
                    .catalog_dir_for(&block(16))
                    .unwrap();
                assert_eq!(ap.file_name(), bp.file_name());
                assert_ne!(ap, bp);
                assert!(ap.starts_with(dir.path().join("a/shared/paged")));
                assert!(bp.starts_with(dir.path().join("b/shared/paged")));
            } else {
                for namespace in [&a, &b] {
                    assert_eq!(namespace.store.scan().unwrap()[0].id, block(16));
                }
                assert!(a.store.root().ends_with("a/shared"));
                assert!(b.store.root().ends_with("b/shared"));
            }
            drop(a);
            drop(b);
            drop(root);
            let restarted = open(dir.path(), &config, origin.clone());
            let a = restarted
                .for_namespace(&NamespaceId::named("a"))
                .await
                .unwrap();
            let b = restarted
                .for_namespace(&NamespaceId::named("b"))
                .await
                .unwrap();
            tokio::join!(read(&a), read(&b));
            assert_eq!(
                origin.reads.load(Ordering::SeqCst),
                2,
                "restart must recover both namespace caches"
            );
        }
    }

    #[tokio::test]
    async fn interrupted_namespace_creation_recovers_and_symlinks_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("partial")).unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        let partial = root
            .for_namespace(&NamespaceId::named("partial"))
            .await
            .unwrap();
        read(&partial).await;
        assert!(dir
            .path()
            .join("partial/shared/cache_geometry.json")
            .exists());
        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join("alias")).unwrap();
        assert!(root
            .for_namespace(&NamespaceId::named("alias"))
            .await
            .is_err());
        assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
        drop(partial);
        drop(root);
        let lock = Arc::new(CacheRootLock::acquire(dir.path()).unwrap());
        assert!(Worker::open_namespaces(
            &config(),
            lock,
            Arc::new(Origin::default()),
            WorkerMetrics::new(1024)
        )
        .is_err());
    }

    #[tokio::test]
    async fn cache_root_alias_and_canonical_root_share_journal_identity() {
        let dir = tempfile::tempdir().unwrap();
        let canonical = dir.path().join("cache");
        let alias = dir.path().join("alias");
        std::fs::create_dir(&canonical).unwrap();
        std::os::unix::fs::symlink(&canonical, &alias).unwrap();
        let origin = Arc::new(Origin::default());
        let worker = open(&alias, &config(), origin.clone());
        read(&worker).await;
        let reads = origin.reads.load(Ordering::SeqCst);
        assert!(reads > 0);
        worker.checkpoint_catalog().await.unwrap();
        drop(worker);
        let worker = open(&canonical, &config(), origin.clone());
        read(&worker).await;
        assert_eq!(origin.reads.load(Ordering::SeqCst), reads);
    }

    #[tokio::test]
    async fn cancelled_initializer_is_published_once_and_drained() {
        let dir = tempfile::tempdir().unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        let registry = root.registry().unwrap();
        let guard = registry.initialize.lock().await;
        let request = root.clone();
        let task =
            tokio::spawn(async move { request.for_namespace(&NamespaceId::named("new")).await });
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while registry.initializers.active_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        task.abort();
        let _ = task.await;
        drop(guard);
        root.drain_namespace_initializers().await;
        assert_eq!(registry.snapshot().len(), 2);
        let a = root
            .for_namespace(&NamespaceId::named("new"))
            .await
            .unwrap();
        let b = root
            .for_namespace(&NamespaceId::named("new"))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert!(a
            .staging_file()
            .unwrap()
            .path()
            .starts_with(dir.path().join("new/shared")));
    }

    #[tokio::test]
    async fn foreground_capacity_is_shared_across_namespaces() {
        for paged in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config();
            cfg.capacity_bytes = 4 * disk_unit();
            if !paged {
                cfg.l2_page_size_bytes = 0;
            }
            let root = open(dir.path(), &cfg, Arc::default());
            for name in ["a", "b", "c", "d", "e"] {
                read(&root.for_namespace(&NamespaceId::named(name)).await.unwrap()).await;
                assert!(
                    root.namespace_runtimes()
                        .iter()
                        .map(|w| w.resident_bytes())
                        .sum::<u64>()
                        <= cfg.capacity_bytes
                );
            }
        }
    }

    #[tokio::test]
    async fn unscoped_v1_and_v2_operations_select_default_namespace() {
        use talon_transport::{codec, data, envelope, ControlMessage, FrameHeader, HEADER_LEN};
        let dir = tempfile::tempdir().unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        let default = root.for_namespace(&NamespaceId::default()).await.unwrap();
        // An earlier named request must not make omission inherit that namespace.
        root.for_namespace(&NamespaceId::named("previous"))
            .await
            .unwrap();
        let mut frames = vec![
            data::encode_request(1, &request()).unwrap(),
            data::encode_cached_request(
                2,
                &CachedRangeRequest {
                    object: request().object,
                    version: Version::new("v1"),
                    offset: 0,
                    len: 4,
                },
            )
            .unwrap(),
            data::encode_versioned_request(
                3,
                &data::VersionedRangeRequest {
                    request: request(),
                    version: Version::new("v1"),
                    object_len: 64,
                },
            )
            .unwrap(),
            data::encode_put_header(
                4,
                &data::PutRequest {
                    object: request().object,
                    body_len: 16,
                },
            )
            .unwrap(),
            data::encode_delete(
                5,
                &data::DeleteRequest {
                    object: request().object,
                },
            )
            .unwrap(),
            data::encode_cached_block_put_header(
                6,
                &CachedBlockPutRequest {
                    block: block(16),
                    object_len: 64,
                    body_len: 16,
                },
            )
            .unwrap(),
        ];
        for message in [
            ControlMessage::StatObject {
                object: request().object,
            },
            ControlMessage::ListObjects {
                prefix: "s3/bucket".into(),
            },
            ControlMessage::LoadBlock {
                block: block(16),
                len: 16,
            },
            ControlMessage::BatchLoad {
                blocks: vec![talon_transport::LoadBlockRequest {
                    block: block(16),
                    len: 16,
                }],
            },
        ] {
            frames.push(codec::encode(7, &message).unwrap());
        }
        let trace = talon_telemetry::TraceContext::from_w3c(
            "00-11111111111111111111111111111111-2222222222222222-01",
            None,
        )
        .unwrap();
        for frame in frames {
            let kind = FrameHeader::decode(&frame).unwrap().msg_type;
            for version in [1, 2] {
                if version == 2 && !envelope::supports_v2(kind) {
                    continue;
                }
                let mut wire = frame.clone();
                if version == 2 {
                    envelope::encode(&mut wire, Some(&trace), Some([1; 16])).unwrap();
                }
                let header = FrameHeader::decode(&wire).unwrap();
                let resolved = root
                    .for_request(&header, &wire[HEADER_LEN..])
                    .await
                    .unwrap();
                assert!(Arc::ptr_eq(&resolved, &default), "{kind:?} v{version}");
                assert!(resolved.store.root().ends_with("default/shared"));
            }
        }
        assert_eq!(root.namespace_runtimes().len(), 2);
        assert!(!dir.path().join("unattributed").exists());
    }

    #[tokio::test]
    async fn unspecified_and_explicit_default_share_one_namespace() {
        let dir = tempfile::tempdir().unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        let legacy = root
            .for_namespace(&NamespaceId::Unattributed)
            .await
            .unwrap();
        let named = root
            .for_namespace(&NamespaceId::named("default"))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&legacy, &named));
        read(&legacy).await;
        assert_eq!(named.block_count(), 1);
        assert!(named.store.root().ends_with("default/shared"));
        assert!(!dir.path().join("unattributed").exists());
        for name in ["../escape", ".", "..", "a/b", "a\\b", ""] {
            assert!(root.for_namespace(&NamespaceId::named(name)).await.is_err());
        }
    }

    #[tokio::test]
    async fn policies_control_geometry_and_idle_expiration_independently() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        config.namespaces.insert(
            "short".into(),
            NamespaceCacheConfig {
                page_tti_hours: Some(1),
                ..Default::default()
            },
        );
        config.namespaces.insert(
            "long".into(),
            NamespaceCacheConfig {
                l2_page_size_bytes: Some(8),
                page_tti_hours: Some(2),
                ..Default::default()
            },
        );
        let root = open(dir.path(), &config, Arc::default());
        let short = root
            .for_namespace(&NamespaceId::named("short"))
            .await
            .unwrap();
        let long = root
            .for_namespace(&NamespaceId::named("long"))
            .await
            .unwrap();
        let inherited = root
            .for_namespace(&NamespaceId::named("unconfigured"))
            .await
            .unwrap();
        assert_eq!(inherited.block_size, 16);
        assert_eq!(inherited.paged_page_size(), Some(4));
        assert_eq!(inherited.page_gc_config.tti_ms, 0);
        assert_eq!(long.block_size, 16);
        assert_eq!(long.paged_page_size(), Some(8));
        for worker in [&short, &long] {
            worker.page_clock.set(10_000);
            read(worker).await;
        }
        assert_eq!(short.logical_resident_bytes(), 4);
        assert_eq!(long.logical_resident_bytes(), 8);
        for worker in [&short, &long] {
            worker.page_clock.set(10_000 + 3_600_001);
        }
        assert_eq!(short.gc_once().await.bytes, 4);
        assert_eq!(long.gc_once().await.bytes, 0);
        assert_eq!(short.block_count(), 0);
        assert_eq!(long.logical_resident_bytes(), 8);
        assert!(long.load_block(&block(32), 32).await.is_err());
        long.load_block(&block(16), 16).await.unwrap();
    }

    #[tokio::test]
    async fn one_l1_budget_and_load_budget_cover_all_namespaces() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        config.l1_capacity_bytes = 4;
        config.l1_page_size_bytes = 4;
        config.load_inflight_bytes = 32;
        let root = open(dir.path(), &config, Arc::default());
        let a = root.for_namespace(&NamespaceId::named("a")).await.unwrap();
        let b = root.for_namespace(&NamespaceId::named("b")).await.unwrap();
        tokio::join!(read(&a), read(&b));
        assert!(a.l1_resident_bytes() + b.l1_resident_bytes() <= 4);
        assert!(Arc::ptr_eq(&a.load_slots, &b.load_slots));
        assert!(Arc::ptr_eq(&a.load_bytes, &b.load_bytes));
        assert_eq!(a.load_inflight_bytes, 32);
        assert_eq!(b.load_inflight_bytes, 32);
        let reservation = a.load_bytes.clone().try_acquire_many_owned(32).unwrap();
        assert!(b.load_bytes.try_acquire().is_err());
        assert!(root.load_bytes.try_acquire().is_err());
        drop(reservation);
        assert_eq!(b.load_bytes.available_permits(), 32);
        assert!(Arc::ptr_eq(
            a.background_budget.as_ref().unwrap(),
            b.background_budget.as_ref().unwrap()
        ));
    }

    #[tokio::test]
    async fn namespace_checkpoints_follow_shutdown_across_lazy_open() {
        let dir = tempfile::tempdir().unwrap();
        let root = open(dir.path(), &config(), Arc::default());
        let initialized = root
            .for_namespace(&NamespaceId::named("initialized"))
            .await
            .unwrap();
        for worker in [root.default_runtime(), &initialized] {
            tokio::time::timeout(Duration::from_secs(2), worker.checkpoint_catalog())
                .await
                .expect("catalog checkpoints should start after recovery")
                .unwrap();
        }

        root.stop_storage_checkpoints();
        let late = root
            .for_namespace(&NamespaceId::named("late"))
            .await
            .unwrap();
        for worker in [root.default_runtime(), &initialized, &late] {
            let error = tokio::time::timeout(Duration::from_secs(2), worker.checkpoint_catalog())
                .await
                .expect("checkpoint stop should release waiters")
                .unwrap_err();
            assert_eq!(
                error.downcast_ref::<std::io::Error>().unwrap().kind(),
                std::io::ErrorKind::Interrupted,
            );
        }
    }

    #[tokio::test]
    async fn block_catalogs_follow_namespace_and_scope_indexes_through_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let root = open(dir.path(), &cfg, Arc::default());
        let namespace = NamespaceId::named("a");
        let a = root.for_namespace(&namespace).await.unwrap();
        let scope = format!("v1-{}", "a".repeat(64));
        let scoped = root
            .registry()
            .unwrap()
            .resolve(
                &namespace,
                Some(scope.parse().unwrap()),
                Arc::new(Origin::default()),
            )
            .await
            .unwrap();
        let identities = [
            (
                "default/shared".to_owned(),
                root.default_runtime().clone(),
                b"root",
            ),
            ("a/shared".to_owned(), a, b"name"),
            (format!("a/scopes/{scope}"), scoped, b"cred"),
        ];
        for (path, worker, payload) in &identities {
            worker
                .commit_fetched_page(
                    &block(16),
                    PageIndex(0),
                    16,
                    Bytes::copy_from_slice(*payload),
                )
                .await
                .unwrap();
            assert!(dir
                .path()
                .join(path)
                .join(crate::store::catalog::DIRECTORY)
                .join("CURRENT")
                .is_file());
        }
        assert!(!dir.path().join(crate::store::catalog::DIRECTORY).exists());
        assert!(!Arc::ptr_eq(&identities[0].1.index, &identities[1].1.index));
        assert!(!Arc::ptr_eq(&identities[1].1.index, &identities[2].1.index));
        let read_current = || {
            identities.each_ref().map(|(_, worker, _)| {
                std::fs::read(
                    worker
                        .store
                        .root()
                        .join(crate::store::catalog::DIRECTORY)
                        .join("CURRENT"),
                )
                .unwrap()
            })
        };
        let before = read_current();
        let background = super::super::background::WorkerBackground::start(root.clone(), &cfg);
        background.shutdown().await;
        assert_eq!(
            read_current(),
            before,
            "shutdown must leave catalog records in the WAL"
        );
        drop(identities);
        drop(root);
        let root = open(dir.path(), &cfg, Arc::default());
        let workers = root.namespace_runtimes();
        assert_eq!(workers.len(), 3);
        for (path, payload) in [
            ("default/shared".to_owned(), b"root"),
            ("a/shared".to_owned(), b"name"),
            (format!("a/scopes/{scope}"), b"cred"),
        ] {
            let worker = workers
                .iter()
                .find(|w| w.store.root() == dir.path().join(&path))
                .unwrap();
            assert_eq!(worker.index.len(), 1);
            assert_eq!(
                worker
                    .paged
                    .as_ref()
                    .unwrap()
                    .get_page_bytes(&block(16), PageIndex(0), 4)
                    .await
                    .unwrap()
                    .as_ref(),
                payload
            );
        }
    }

    #[tokio::test]
    async fn catalog_startup_restores_mixed_residency_policy_totals_and_page_ages() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let root = open(dir.path(), &cfg, Arc::default());
        let worker = root.default_runtime();
        let paged = block(16);
        let mut whole = paged.clone();
        whole.offset = 16;
        let file = Bytes::from_static(b"whole");
        worker.store.put(&whole, file.clone()).await.unwrap();
        worker.page_clock.set(10_000);
        for (page, data) in [(0, b"left"), (1, b"next")] {
            worker
                .commit_fetched_page(&paged, PageIndex(page), 16, Bytes::copy_from_slice(data))
                .await
                .unwrap();
        }
        worker.store.put(&paged, file.clone()).await.unwrap(); // Hidden by the paged row.
        worker.checkpoint_catalog().await.unwrap();
        let report = worker.checkpoint_access_times().await;
        assert_eq!((report.blocks, report.failures), (1, 0));
        let age = 10_001;
        worker.page_clock.set(age);
        worker
            .page_lifecycle
            .block(&paged)
            .acquire(PageIndex(1))
            .unwrap()
            .record_access(age);
        let background = super::super::background::WorkerBackground::start(root.clone(), &cfg);
        background.shutdown().await;

        let expected = (
            worker.index.len(),
            worker.index.page_count(),
            worker.index.resident_bytes(),
            worker.lru.total_bytes(),
            worker.lru.len(),
        );
        assert_eq!((expected.0, expected.1, expected.4), (2, 2, 3));
        assert_eq!(expected.2, expected.3);
        assert_eq!(expected.2, 3 * disk_unit());
        drop(root);

        let root = open(dir.path(), &cfg, Arc::default());
        let worker = root.default_runtime();
        assert_eq!(
            (
                worker.index.len(),
                worker.index.page_count(),
                worker.index.resident_bytes(),
                worker.lru.total_bytes(),
                worker.lru.len()
            ),
            expected
        );
        assert_eq!(
            worker.page_lifecycle.block(&paged).last_access(0),
            Some(10_000)
        );
        assert_eq!(
            worker.page_lifecycle.block(&paged).last_access(1),
            Some(age)
        );
        assert_eq!(worker.page_gc_metrics.missing.get(), 0);
        assert_eq!(worker.store.get_bytes(&whole).await.unwrap(), file);
        assert_eq!(worker.store.get_bytes(&paged).await.unwrap(), file);
        assert_eq!(
            worker
                .paged
                .as_ref()
                .unwrap()
                .get_page_bytes(&paged, PageIndex(1), 4)
                .await
                .unwrap(),
            Bytes::from_static(b"next")
        );
    }

    #[tokio::test]
    async fn catalog_recovery_counts_only_final_ages_for_resident_pages() {
        use crate::fs::page_access_shard::{self, Address};
        use crate::index::access::CheckpointLock;

        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let root = open(dir.path(), &cfg, Arc::default());
        let worker = root.default_runtime();
        let block = block(16);
        worker.page_clock.set(10_000);
        for page in [0, 1, 2] {
            worker
                .commit_fetched_page(&block, PageIndex(page), 16, Bytes::from_static(b"page"))
                .await
                .unwrap();
        }
        assert_eq!(worker.checkpoint_access_times().await.blocks, 1);
        let paged = worker.paged.as_ref().unwrap();
        let block_dir = paged.dir_for(&block);
        let shard_dir = block_dir.parent().unwrap();
        let shard = crate::fs::storage_address::disk_shard(&block);
        let slot = worker.index.with_pages(&block, false, |slot, _| slot);
        let (address, _) = worker.page_lifecycle.recovery_entry(slot.unwrap()).unwrap();
        assert!(matches!(address, Address::Catalog(_)));
        let (mut journal, _) = worker
            .index
            .page_checkpoints()
            .checkpoint_journal(shard, 0, CheckpointLock::Wait)
            .unwrap();
        // Remove the baseline ages, then replay a valid, a future and a
        // nonresident page age for the same catalog incarnation.
        for records in [&[][..], &[(1, 10_001), (2, u64::MAX), (3, 10_001)][..]] {
            let bytes = page_access_shard::prepare(
                shard_dir,
                paged.page_size(),
                journal,
                false,
                std::iter::once((address, records, records.is_empty())),
            )
            .unwrap();
            (journal, _) =
                page_access_shard::flush(shard_dir, paged.page_size(), journal, false, bytes, None)
                    .await
                    .unwrap();
        }
        drop(root);

        let root = open(dir.path(), &cfg, Arc::default());
        let worker = root.default_runtime();
        let state = worker.page_lifecycle.block(&block);
        assert_eq!(worker.index.page_count(), 3);
        assert_eq!(state.last_access(0), None);
        assert_eq!(state.last_access(1), Some(10_001));
        assert_eq!(state.last_access(2), None);
        assert_eq!(worker.page_gc_metrics.missing.get(), 2);
        assert_eq!(worker.page_gc_metrics.future.get(), 1);
        assert_eq!(worker.page_gc_metrics.corrupt.get(), 0);
        assert_eq!(worker.index.page_checkpoints().checkpoint_backlog().1, 1);
    }

    #[tokio::test]
    async fn root_level_catalog_is_rejected_without_modifying_old_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let legacy = dir.path().join(crate::store::catalog::DIRECTORY);
        std::fs::create_dir(&legacy).unwrap();
        std::fs::write(legacy.join("CURRENT"), b"old root-level metadata").unwrap();
        let error = Worker::open_namespaces(
            &config(),
            Arc::new(CacheRootLock::acquire(dir.path()).unwrap()),
            Arc::new(Origin::default()),
            WorkerMetrics::new(0),
        )
        .err()
        .unwrap();
        assert!(error
            .to_string()
            .contains("root-level cache catalog is unsupported"));
        assert_eq!(
            std::fs::read(legacy.join("CURRENT")).unwrap(),
            b"old root-level metadata"
        );
        assert!(!dir.path().join("default").exists());
    }

    #[tokio::test]
    async fn journal_checkpoints_share_namespace_budget_after_background_start() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        config.background_io_concurrency = 1;
        config.background_io_max_mb_per_sec = 0;
        config.background_delete_max_per_sec = 0;
        config.small_object_threshold_bytes = 8;
        config.small_object_segment_bytes = 128 << 10;
        let root = open(dir.path(), &config, Arc::default());
        let namespace = root.for_namespace(&NamespaceId::named("a")).await.unwrap();
        read(&namespace).await;
        let small = root.small.as_ref().unwrap().clone();
        small
            .put(&block(16), Bytes::from_static(b"x"))
            .await
            .unwrap();
        let permit = namespace.background_budget.as_ref().unwrap().io().await;
        let background = super::super::background::WorkerBackground::start(root.clone(), &config);
        let worker = root.clone();
        let mut checkpoint = tokio::spawn(async move { worker.checkpoint_catalog().await });
        let mut small_checkpoint = tokio::spawn(async move { small.maintain(true).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            for path in [
                "default/shared/.paged-catalog/journal.00000000000000000002",
                "default/shared/small/metadata/journal.00000000000000000002",
            ] {
                while !dir.path().join(path).exists() {
                    tokio::task::yield_now().await;
                }
            }
        })
        .await
        .unwrap();
        let blocked = tokio::time::timeout(Duration::from_millis(20), &mut checkpoint).await;
        let small_blocked =
            tokio::time::timeout(Duration::from_millis(20), &mut small_checkpoint).await;
        drop(permit);
        assert!(
            blocked.is_err(),
            "catalog snapshot must share the namespace I/O permit"
        );
        assert!(
            small_blocked.is_err(),
            "background startup must preserve the small-store shared I/O permit"
        );
        tokio::time::timeout(Duration::from_secs(2), checkpoint)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), small_checkpoint)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        background.shutdown().await;
    }

    #[tokio::test]
    async fn exact_reads_keep_namespace_and_credential_scope_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        config.small_object_threshold_bytes = 1 << 20;
        config.small_object_segment_bytes = 2 << 20;
        config.capacity_bytes = 32 << 20;
        let http = Arc::new(CredentialHttp::default());
        let root = open_broker(dir.path(), &config, http);
        let request = talon_transport::data::VersionedRangeRequest {
            request: request(),
            version: Version::new("v1"),
            object_len: 64,
        };
        let frame = |namespace| {
            talon_transport::data::encode_exact_namespace_request(
                1,
                &talon_transport::data::NamespaceScopedVersionedRange {
                    namespace: NamespaceId::named(namespace),
                    request: request.clone(),
                },
            )
            .unwrap()
        };
        let a = select_broker(&root, "role-a", frame("a")).await.unwrap();
        let b = select_broker(&root, "role-b", frame("a")).await.unwrap();
        let c = select_broker(&root, "role-a", frame("b")).await.unwrap();
        a.serve_exact(&request.request, &request.version, request.object_len)
            .await
            .unwrap();
        assert_eq!(a.block_count(), 1);
        assert_eq!(b.block_count(), 0);
        assert_eq!(c.block_count(), 0);
        b.serve_exact(&request.request, &request.version, request.object_len)
            .await
            .unwrap();
        c.serve_exact(&request.request, &request.version, request.object_len)
            .await
            .unwrap();
        assert_eq!(b.block_count(), 1);
        assert_eq!(c.block_count(), 1);
    }

    #[tokio::test]
    async fn conflicting_carriers_and_geometry_changes_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        let root = open(dir.path(), &config, Arc::default());
        let mut frame = talon_transport::data::encode_namespace_request(
            1,
            &talon_transport::data::NamespaceScopedRange {
                namespace: NamespaceId::named("a"),
                request: request(),
            },
        )
        .unwrap();
        talon_transport::envelope::encode_namespace(&mut frame, &NamespaceId::named("b")).unwrap();
        let header = talon_transport::FrameHeader::decode(&frame).unwrap();
        assert!(root
            .for_request(&header, &frame[talon_transport::HEADER_LEN..])
            .await
            .is_err());
        let a = root.for_namespace(&NamespaceId::named("a")).await.unwrap();
        read(&a).await;
        drop(a);
        drop(root);
        config.namespaces.insert(
            "a".into(),
            NamespaceCacheConfig {
                l2_page_size_bytes: Some(8),
                ..Default::default()
            },
        );
        let lock = Arc::new(CacheRootLock::acquire(dir.path()).unwrap());
        assert!(Worker::open_namespaces(
            &config,
            lock,
            Arc::new(Origin::default()),
            WorkerMetrics::new(1024)
        )
        .is_err());
    }
    #[tokio::test]
    async fn mixed_namespace_wire_requests_isolate_reads_admission_load_and_batch_load() {
        use talon_transport::{codec, data, ControlMessage, Flags, FrameHeader, HEADER_LEN};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        async fn exchange(
            stream: &mut tokio::net::TcpStream,
            mut frame: Vec<u8>,
            namespace: Option<&str>,
            body: &[u8],
        ) -> (FrameHeader, Vec<u8>) {
            if let Some(namespace) = namespace {
                talon_transport::envelope::encode_namespace(
                    &mut frame,
                    &NamespaceId::named(namespace),
                )
                .unwrap();
            }
            stream.write_all(&frame).await.unwrap();
            stream.write_all(body).await.unwrap();
            stream.flush().await.unwrap();
            let mut header = [0; HEADER_LEN];
            stream.read_exact(&mut header).await.unwrap();
            let header = FrameHeader::decode(&header).unwrap();
            let mut body = vec![0; header.length as usize];
            stream.read_exact(&mut body).await.unwrap();
            (header, body)
        }
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config();
        cfg.l2_page_size_bytes = 0;
        let worker = open_broker(dir.path(), &cfg, Arc::new(CredentialHttp::default()));
        let obs = Arc::new(
            crate::WorkerObservability::new(
                "test".into(),
                talon_core::NodeInfo {
                    id: talon_core::NodeId::new("worker"),
                    address: "127.0.0.1:0".into(),
                    role: talon_core::NodeRole::Worker,
                },
                "127.0.0.1:0".into(),
                cfg.capacity_bytes,
                worker.index.clone(),
                worker.inflight.clone(),
            )
            .unwrap(),
        );
        obs.attach_namespace_runtime(&worker);
        obs.readiness().set_backend_ready(true);
        obs.readiness().set_store_ready(true);
        obs.readiness().set_control_registered(true);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_worker = worker.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            crate::tokio_conn::handle_conn(stream, server_worker, obs)
                .await
                .unwrap();
        });
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        // Same physical connection switches namespace on every request.
        let admission = data::encode_cached_block_put_header(
            1,
            &CachedBlockPutRequest {
                block: block(16),
                object_len: 64,
                body_len: 16,
            },
        )
        .unwrap();
        assert!(!exchange(&mut stream, admission, Some("a"), &[42; 16])
            .await
            .0
            .flags
            .contains(Flags::ERROR));
        let cached = || {
            data::encode_cached_request(
                2,
                &CachedRangeRequest {
                    object: request().object,
                    version: Version::new("v1"),
                    offset: 0,
                    len: 4,
                },
            )
            .unwrap()
        };
        for namespace in [None, Some("b")] {
            let (header, body) = exchange(&mut stream, cached(), namespace, &[]).await;
            assert!(header.flags.contains(Flags::ERROR));
            assert_eq!(
                data::decode_error_payload(&body).code,
                talon_transport::DataErrorCode::CacheMiss
            );
        }
        assert_eq!(
            exchange(&mut stream, cached(), Some("a"), &[]).await.1,
            [42; 4]
        );
        // V3 metadata selects the namespace without changing the versioned read body.
        let versioned = data::encode_versioned_request(
            8,
            &data::VersionedRangeRequest {
                request: data::RangeRequest {
                    object: request().object,
                    offset: 0,
                    len: 4,
                },
                version: Version::new("v1"),
                object_len: 64,
            },
        )
        .unwrap();
        let (header, body) = exchange(&mut stream, versioned, Some("a"), &[]).await;
        assert!(!header.flags.contains(Flags::ERROR));
        assert_eq!(body, [42; 4]);
        let load = codec::encode(
            3,
            &ControlMessage::LoadBlock {
                block: block(16),
                len: 16,
            },
        )
        .unwrap();
        let (header, body) = exchange(&mut stream, load, Some("b"), &[]).await;
        let mut full = header.encode().to_vec();
        full.extend(body);
        assert!(matches!(
            codec::decode(&full).unwrap().1,
            ControlMessage::Ack { ok: true, .. }
        ));
        assert_eq!(
            exchange(&mut stream, cached(), Some("b"), &[]).await.1,
            [0, 1, 2, 3]
        );
        assert_eq!(
            exchange(&mut stream, cached(), Some("a"), &[]).await.1,
            [42; 4]
        );
        let load = codec::encode(
            4,
            &ControlMessage::BatchLoad {
                blocks: vec![talon_transport::LoadBlockRequest {
                    block: block(16),
                    len: 16,
                }],
            },
        )
        .unwrap();
        let (header, body) = exchange(&mut stream, load, None, &[]).await;
        let mut full = header.encode().to_vec();
        full.extend(body);
        assert!(
            matches!(codec::decode(&full).unwrap().1, ControlMessage::BatchLoadResult { failures } if failures.is_empty())
        );
        assert_eq!(
            exchange(&mut stream, cached(), None, &[]).await.1,
            [0, 1, 2, 3]
        );
        for name in ["default", "a", "b"] {
            assert_eq!(
                worker
                    .for_namespace(&NamespaceId::named(name))
                    .await
                    .unwrap()
                    .block_count(),
                1
            );
        }
        let put = data::encode_put_header(
            5,
            &data::PutRequest {
                object: request().object,
                body_len: 16,
            },
        )
        .unwrap();
        assert!(!exchange(&mut stream, put, Some("a"), &[99; 16])
            .await
            .0
            .flags
            .contains(Flags::ERROR));
        assert_eq!(
            exchange(&mut stream, cached(), Some("a"), &[]).await.1,
            [99; 4]
        );
        assert_eq!(
            exchange(&mut stream, cached(), Some("b"), &[]).await.1,
            [0, 1, 2, 3]
        );
        let delete = data::encode_delete(
            6,
            &data::DeleteRequest {
                object: request().object,
            },
        )
        .unwrap();
        assert!(!exchange(&mut stream, delete, Some("a"), &[])
            .await
            .0
            .flags
            .contains(Flags::ERROR));
        assert!(exchange(&mut stream, cached(), Some("a"), &[])
            .await
            .0
            .flags
            .contains(Flags::ERROR));
        assert_eq!(
            exchange(&mut stream, cached(), None, &[]).await.1,
            [0, 1, 2, 3]
        );
        // v4 admissions retain the raw response body and echo the request
        // version. This connection can switch credentials just like namespaces.
        let mut admission = data::encode_cached_block_put_header(
            9,
            &CachedBlockPutRequest {
                block: block(16),
                object_len: 64,
                body_len: 16,
            },
        )
        .unwrap();
        talon_transport::envelope::encode_credential_broker(&mut admission, &broker_config("a"))
            .unwrap();
        let (header, body) = exchange(&mut stream, admission, None, &[51; 16]).await;
        assert_eq!(header.version, 4);
        assert!(!header.flags.contains(Flags::ERROR));
        assert!(body.is_empty());
        for (id, expected) in [("a", Some(vec![51; 4])), ("b", None)] {
            let mut frame = cached();
            talon_transport::envelope::encode_credential_broker(&mut frame, &broker_config(id))
                .unwrap();
            let (header, body) = exchange(&mut stream, frame, None, &[]).await;
            assert_eq!(header.version, 4);
            if let Some(expected) = expected {
                assert!(!header.flags.contains(Flags::ERROR));
                assert_eq!(body, expected);
            } else {
                assert_eq!(
                    data::decode_error_payload(&body).code,
                    talon_transport::DataErrorCode::CacheMiss
                );
            }
        }
        let scoped = select_broker(&worker, "a", cached()).await.unwrap();
        let scope_root = scoped.store.root().to_path_buf();
        std::fs::rename(&scope_root, scope_root.with_extension("saved")).unwrap();
        std::fs::write(&scope_root, b"block disk writes").unwrap();
        let mut other = block(16);
        other.object.object_path = "failed-admission".into();
        let mut admission = data::encode_cached_block_put_header(
            10,
            &CachedBlockPutRequest {
                block: other,
                object_len: 64,
                body_len: 16,
            },
        )
        .unwrap();
        talon_transport::envelope::encode_credential_broker(&mut admission, &broker_config("a"))
            .unwrap();
        let (header, body) = exchange(&mut stream, admission, None, &[51; 16]).await;
        assert_eq!(header.version, 4);
        assert!(header.flags.contains(Flags::ERROR));
        assert_eq!(
            data::decode_error_payload(&body).code,
            talon_transport::DataErrorCode::Unavailable
        );
        drop(stream);
        server.await.unwrap();
    }
}
