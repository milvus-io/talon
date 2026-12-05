//! A sharded, bounded cache of open descriptors for immutable cache files.
//!
//! Both cache stores serve reads by handing a file descriptor to `sendfile`.
//! The files behind those descriptors are immutable and content-addressed:
//! once written and committed, the bytes at a given path never change. That
//! makes the `openat` + `statx` pair on the serving path pure overhead — path
//! resolution, inode lookup, and `stx_size` all return the same answer every
//! time, while contending on the same inode and dentry across every worker
//! thread.
//!
//! Shared by [`WholeBlockStore`](crate::WholeBlockStore), which caches one
//! descriptor per `.blk` file, and [`PagedBlockStore`](crate::PagedBlockStore),
//! which caches one per `.page` file. The paged store needs it more: a
//! cross-page read opens *every* page it touches, so the per-request `openat`
//! count scales with the span rather than being one per request.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

/// Number of shards in the whole-block open-fd cache. Sharding keeps the per-request
/// lookup off a single global lock when many connections hit distinct files.
const FD_CACHE_SHARDS: usize = 16;

/// A cached, shared descriptor for an immutable cache file.
#[derive(Clone)]
pub(crate) struct CachedFd {
    pub(crate) fd: Arc<OwnedFd>,
    pub(crate) len: u64,
}

/// A sharded, bounded cache of open descriptors.
///
/// Cache hits share a read lock; insertion and invalidation take a write lock.
/// File opens and reads happen outside the shard locks.
///
/// Eviction is a simple random-ish replacement within a shard (drop one
/// arbitrary entry when full). Entries are equally hot in the steady state and
/// the cost of a miss is exactly the old behaviour — one `openat` — so a
/// precise LRU is not worth the extra bookkeeping on this path.
pub(crate) struct FdCache {
    shards: Vec<RwLock<Shard>>,
}

#[derive(Default)]
struct Shard {
    entries: HashMap<PathBuf, CachedFd>,
    generation: u64,
    capacity: usize,
}

impl Shard {
    fn insert(&mut self, path: PathBuf, entry: CachedFd) {
        if self.capacity == 0 {
            return;
        }
        if self.entries.len() >= self.capacity && !self.entries.contains_key(&path) {
            if let Some(victim) = self.entries.keys().next().cloned() {
                self.entries.remove(&victim);
            }
        }
        self.entries.insert(path, entry);
    }
}

impl FdCache {
    /// Whole-block cache with a worker-wide descriptor limit.
    pub(crate) fn new(capacity: usize) -> Self {
        Self::with_capacity(FD_CACHE_SHARDS, capacity)
    }

    /// Paged cache spreads its larger working set across more locks.
    pub(crate) fn for_pages(capacity: usize) -> Self {
        Self::with_capacity(128, capacity)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.read().unwrap().entries.len())
            .sum()
    }

    /// Distribute a total capacity across at most `shards` shards without
    /// rounding up. Small caches use fewer shards; zero keeps one empty shard.
    pub(crate) fn with_capacity(shards: usize, capacity: usize) -> Self {
        assert!(shards > 0, "FD cache needs at least one shard");
        let shards = shards.min(capacity.max(1));
        Self {
            shards: (0..shards)
                .map(|i| {
                    RwLock::new(Shard {
                        capacity: capacity / shards + usize::from(i < capacity % shards),
                        ..Default::default()
                    })
                })
                .collect(),
        }
    }

    fn shard_for(&self, path: &Path) -> &RwLock<Shard> {
        let mut hasher = DefaultHasher::new();
        path.hash(&mut hasher);
        &self.shards[(hasher.finish() as usize) % self.shards.len()]
    }

    pub(crate) fn get(&self, path: &Path) -> Option<CachedFd> {
        self.get_or_generation(path).ok()
    }

    fn get_or_generation(&self, path: &Path) -> Result<CachedFd, u64> {
        let shard = self.shard_for(path);
        let guard = shard.read().unwrap_or_else(|e| e.into_inner());
        guard.entries.get(path).cloned().ok_or(guard.generation)
    }

    pub(crate) fn insert(&self, path: PathBuf, entry: CachedFd) {
        let shard = self.shard_for(&path);
        let mut guard = shard.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(path, entry);
    }

    fn finish_open(&self, path: PathBuf, entry: CachedFd, generation: u64) -> CachedFd {
        let shard = self.shard_for(&path);
        let mut guard = shard.write().unwrap_or_else(|e| e.into_inner());
        if guard.generation == generation && guard.capacity > 0 {
            guard.insert(path, entry.clone());
        }
        entry
    }

    pub(crate) fn open_buffered(&self, path: PathBuf) -> std::io::Result<CachedFd> {
        let generation = match self.get_or_generation(&path) {
            Ok(hit) => return Ok(hit),
            Err(generation) => generation,
        };
        let file = std::fs::File::open(&path)?;
        let len = file.metadata()?.len();
        let entry = CachedFd {
            fd: Arc::new(file.into()),
            len,
        };
        Ok(self.finish_open(path, entry, generation))
    }

    /// Open cold descriptors asynchronously. Invalidation during open/stat must
    /// not allow a superseded inode to be inserted after the writer's rename.
    pub(crate) async fn open_native(&self, path: PathBuf) -> std::io::Result<CachedFd> {
        talon_uring::require_ring()?;
        let generation = match self.get_or_generation(&path) {
            Ok(hit) => return Ok(hit),
            Err(generation) => generation,
        };
        let open_path = path.clone();
        let (fd, len) =
            talon_uring::spawn_cancellable(async move { talon_uring::open_read(&open_path).await })
                .await
                .map_err(|e| std::io::Error::other(format!("ring open task stopped: {e}")))??;
        let entry = CachedFd {
            fd: Arc::new(fd),
            len,
        };
        Ok(self.finish_open(path, entry, generation))
    }

    /// Drop any cached descriptor for `path`.
    ///
    /// Called when a file is removed or rewritten so the cache does not pin an
    /// unlinked inode or serve stale bytes. In-flight handles keep the file
    /// alive until they complete, which is exactly the pre-existing behaviour
    /// for a block evicted mid-request.
    pub(crate) fn invalidate(&self, path: &Path) {
        let shard = self.shard_for(path);
        let mut guard = shard.write().unwrap_or_else(|e| e.into_inner());
        guard.generation = guard.generation.wrapping_add(1);
        guard.entries.remove(path);
    }

    /// Drop every cached descriptor whose path lies under `dir`.
    ///
    /// A paged block is a directory of page files; deleting the block unlinks
    /// all of them at once, so every descriptor beneath it must be dropped.
    pub(crate) fn invalidate_prefix(&self, dir: &Path) {
        for shard in &self.shards {
            let mut guard = shard.write().unwrap_or_else(|e| e.into_inner());
            guard.generation = guard.generation.wrapping_add(1);
            guard.entries.retain(|path, _| !path.starts_with(dir));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(path: &Path, bytes: &[u8]) -> CachedFd {
        std::fs::write(path, bytes).unwrap();
        let f = std::fs::File::open(path).unwrap();
        let len = f.metadata().unwrap().len();
        CachedFd {
            fd: Arc::new(OwnedFd::from(f)),
            len,
        }
    }

    #[test]
    fn delayed_open_cannot_repin_an_invalidated_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.blk");
        let cache = FdCache::new(1);
        let generation = cache.get_or_generation(&path).err().unwrap();
        let opened = write(&path, b"old");
        std::fs::remove_file(&path).unwrap();
        cache.invalidate(&path);

        let reader = cache.finish_open(path.clone(), opened, generation);
        assert!(cache.get(&path).is_none());
        assert_eq!(Arc::strong_count(&reader.fd), 1);
    }

    /// A directory unique to the calling test.
    ///
    /// Keyed on the thread id as well as the pid: these tests run concurrently
    /// in one process, and a shared directory let `invalidate_prefix`'s
    /// "unrelated paths survive" assertion race the capacity test's writes.
    fn tmp_dir() -> PathBuf {
        let mut h = DefaultHasher::new();
        std::thread::current().id().hash(&mut h);
        let dir = std::env::temp_dir().join(format!(
            "talon-fdcache-{}-{:016x}",
            std::process::id(),
            h.finish()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn arbitrary_total_capacities_are_respected() {
        let dir = tempfile::tempdir().unwrap();
        let entry = write(&dir.path().join("data"), b"data");
        for capacity in [0, 1, 15, 16, 17, 127, 128, 129, 257] {
            for cache in [FdCache::new(capacity), FdCache::for_pages(capacity)] {
                for i in 0..4096 {
                    cache.insert(PathBuf::from(format!("{i}.page")), entry.clone());
                    assert!(cache.len() <= capacity);
                }
                // The bounded working set fills every shard, including remainder slots.
                assert_eq!(cache.len(), capacity);
                if capacity == 0 {
                    assert!(cache.get(Path::new("4095.page")).is_none());
                }
            }
        }
    }

    #[test]
    fn native_opens_respect_capacity_including_disabled_cache() {
        use std::os::unix::fs::FileExt;
        let dir = tempfile::tempdir().unwrap();
        let paths: Vec<_> = (0..256)
            .map(|i| dir.path().join(format!("{i}.page")))
            .collect();
        for path in &paths {
            std::fs::write(path, b"data").unwrap();
        }
        monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
            .with_iowq_max_workers(1, 1)
            .build()
            .unwrap()
            .block_on(async {
                let ring = talon_uring::LocalRing::enter();
                for capacity in [0, 1, 17, 129] {
                    let cache = FdCache::for_pages(capacity);
                    for path in &paths {
                        let entry = cache.open_native(path.clone()).await.unwrap();
                        assert_eq!(entry.len, 4);
                        let mut data = [0; 4];
                        std::fs::File::from(entry.fd.try_clone().unwrap())
                            .read_exact_at(&mut data, 0)
                            .unwrap();
                        assert_eq!(&data, b"data");
                        assert!(cache.len() <= capacity);
                        if capacity == 0 {
                            assert!(cache.get(path).is_none());
                        } else {
                            let hit = cache.open_native(path.clone()).await.unwrap();
                            assert!(Arc::ptr_eq(&entry.fd, &hit.fd));
                        }
                    }
                }
                ring.drain().await;
            });
    }

    #[test]
    fn eviction_and_disabled_cache_leave_active_readers_valid() {
        use std::os::unix::fs::FileExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data");
        let entry = write(&path, b"data");
        let cache = FdCache::new(1);
        cache.insert(path.clone(), entry);
        let reader = cache.get(&path).unwrap();
        let other = dir.path().join("other");
        cache.insert(other.clone(), write(&other, b"other"));
        assert!(cache.get(&path).is_none());
        let disabled = FdCache::new(0);
        disabled.insert(path.clone(), reader.clone());
        assert!(disabled.get(&path).is_none());
        std::fs::remove_file(&path).unwrap();
        let file = std::fs::File::from(reader.fd.try_clone().unwrap());
        let mut data = [0; 4];
        file.read_exact_at(&mut data, 0).unwrap();
        assert_eq!(&data, b"data");
    }

    #[test]
    fn a_cached_descriptor_round_trips() {
        let dir = tmp_dir();
        let path = dir.join("a.page");
        let cache = FdCache::new(talon_core::WorkerConfig::default().whole_fd_cache_capacity);
        cache.insert(path.clone(), write(&path, b"hello"));
        assert_eq!(cache.get(&path).unwrap().len, 5);
        cache.invalidate(&path);
        assert!(cache.get(&path).is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The bound is what keeps fd usage independent of cache size, so a shard
    /// must never grow past its capacity no matter how many distinct paths hit
    /// it.
    #[test]
    fn a_shard_never_exceeds_its_capacity() {
        let dir = tmp_dir();
        let cache = FdCache::with_capacity(FD_CACHE_SHARDS, FD_CACHE_SHARDS * 2);
        for i in 0..64 {
            let path = dir.join(format!("cap-{i}.page"));
            cache.insert(path.clone(), write(&path, b"x"));
        }
        for shard in &cache.shards {
            assert!(shard.read().unwrap().entries.len() <= 2);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn namespace_stores_share_one_descriptor_limit_and_keep_paths_distinct() {
        use bytes::Bytes;
        use talon_core::{Backend, BlockId, ObjectId, ObjectStore, PageIndex, Version};

        let root = tempfile::tempdir().unwrap();
        let service = crate::store::catalog::service(Arc::new(
            crate::page_access_store::CacheRootLock::acquire(root.path()).unwrap(),
        ))
        .unwrap();
        let whole_fds = Arc::new(FdCache::with_capacity(FD_CACHE_SHARDS, FD_CACHE_SHARDS));
        let page_fds = Arc::new(FdCache::with_capacity(FD_CACHE_SHARDS, FD_CACHE_SHARDS));
        let id = BlockId::new(
            ObjectId::new(Backend::S3, "bucket", "key"),
            0,
            16,
            Version::new("v1"),
        );
        let mut stores = Vec::new();
        for n in 0..64 {
            let path = root.path().join(n.to_string());
            std::fs::create_dir_all(&path).unwrap();
            let catalog = crate::store::catalog::Catalog::with_service(
                &service,
                &path,
                crate::store::catalog::transaction_budget(),
                None,
            )
            .unwrap();
            let whole = crate::WholeBlockStore::open_with_catalog(
                &path,
                whole_fds.clone(),
                catalog.clone(),
            )
            .unwrap();
            let paged = crate::PagedBlockStore::open_with_fd_cache(
                path.join("paged"),
                16,
                page_fds.clone(),
            )
            .unwrap();
            // The same BlockId in every namespace must still resolve its own file.
            let len = n % 16 + 1;
            whole
                .put(&id, Bytes::from(vec![n as u8; len]))
                .await
                .unwrap();
            paged
                .put_page(&id, PageIndex(0), Bytes::from(vec![n as u8; len]))
                .unwrap();
            assert_eq!(whole.get_block(&id).await.unwrap().len, len as u64);
            assert_eq!(paged.get_page(&id, PageIndex(0)).unwrap().len, len as u64);
            assert!(whole_fds.len() <= FD_CACHE_SHARDS);
            assert!(page_fds.len() <= FD_CACHE_SHARDS);
            stores.push((whole, paged, len));
        }
        // Reopen entries evicted by other namespaces without crossing namespaces.
        for (whole, paged, len) in &stores {
            assert_eq!(whole.get_block(&id).await.unwrap().len, *len as u64);
            assert_eq!(paged.get_page(&id, PageIndex(0)).unwrap().len, *len as u64);
            assert!(whole_fds.len() <= FD_CACHE_SHARDS);
            assert!(page_fds.len() <= FD_CACHE_SHARDS);
        }
    }

    #[test]
    fn paged_cache_retains_entries_across_expanded_shards() {
        let dir = tempfile::tempdir().unwrap();
        let entry = write(&dir.path().join("data.page"), b"page");
        let cache = FdCache::for_pages(talon_core::WorkerConfig::default().page_fd_cache_capacity);
        // Reuse one descriptor to exercise routing without requiring thousands
        // of open files. The keys need not name real files for cache lookups.
        let prefix = Path::new("paged-cache-routing");
        let paths: Vec<_> = (0..8192)
            .map(|i| prefix.join(format!("{i}.page")))
            .collect();
        for path in &paths {
            cache.insert(path.clone(), entry.clone());
        }
        // A hard-coded 16-shard modulus would overload some 128-entry shards
        // and evict entries even though the new cache has ample total space.
        for path in &paths {
            let hit = cache
                .get(path)
                .expect("expanded shards retain the working set");
            assert!(Arc::ptr_eq(&hit.fd, &entry.fd));
        }
        cache.invalidate_prefix(prefix);
        assert!(paths.iter().all(|path| cache.get(path).is_none()));
        assert_eq!(cache.len(), 0);
    }

    /// Deleting a paged block unlinks a whole directory of page files at once.
    #[test]
    fn invalidate_prefix_drops_every_descriptor_under_a_directory() {
        let dir = tmp_dir();
        let block = dir.join("block.pages");
        std::fs::create_dir_all(&block).unwrap();
        let other = dir.join("other.page");
        let cache = FdCache::new(talon_core::WorkerConfig::default().whole_fd_cache_capacity);
        for i in 0..4 {
            let path = block.join(format!("{i}.page"));
            cache.insert(path.clone(), write(&path, b"x"));
        }
        cache.insert(other.clone(), write(&other, b"y"));

        cache.invalidate_prefix(&block);

        for i in 0..4 {
            assert!(cache.get(&block.join(format!("{i}.page"))).is_none());
        }
        assert!(cache.get(&other).is_some(), "unrelated paths must survive");
        std::fs::remove_dir_all(&dir).ok();
    }
}
