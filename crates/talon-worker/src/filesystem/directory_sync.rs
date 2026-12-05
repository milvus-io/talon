use crate::filesystem::storage_address::{DiskId, StoreKind};
use std::{
    collections::HashMap, io, os::unix::fs::MetadataExt, path::Path, sync::Mutex, time::SystemTime,
};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Identity {
    dev: u64,
    inode: u64,
    created: SystemTime,
}

#[derive(Clone, Copy, Default)]
struct Shard {
    directory: Option<Identity>,
    block: Option<(DiskId, Identity)>,
}

/// Memoize durable links into the store root and shard. Keep one page
/// directory per shard so memory use is independent of resident block count.
/// The scope lease excludes other writers and block gates exclude removal
/// during fills. Recheck identity for replacements between writes.
#[derive(Default)]
pub(crate) struct DirectorySync {
    shards: Mutex<HashMap<usize, Shard>>,
}

impl DirectorySync {
    pub(crate) fn prepare(&self, id: DiskId, parent: &Path, kind: StoreKind) -> io::Result<()> {
        // Both operations are synchronous here and run on the blocking pool.
        futures::executor::block_on(self.prepare_with(
            id,
            parent,
            kind,
            async |path| {
                let meta = match std::fs::symlink_metadata(path) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        tolerate_mkdir_race(std::fs::create_dir(path))?;
                        std::fs::symlink_metadata(path)?
                    }
                    result => result?,
                };
                identity(meta.is_dir(), meta.dev(), meta.ino(), meta.created())
            },
            async |path| std::fs::File::open(path)?.sync_all(),
        ))
    }

    pub(crate) async fn prepare_on_ring(
        &self,
        id: DiskId,
        parent: &Path,
        kind: StoreKind,
    ) -> io::Result<()> {
        self.prepare_with(
            id,
            parent,
            kind,
            async |path| {
                let meta = match monoio::fs::symlink_metadata(path).await {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        tolerate_mkdir_race(monoio::fs::create_dir(path).await)?;
                        monoio::fs::symlink_metadata(path).await?
                    }
                    result => result?,
                };
                identity(meta.is_dir(), meta.dev(), meta.ino(), meta.created())
            },
            async |path| {
                let file = monoio::fs::File::open(path).await?;
                file.sync_all().await?;
                file.close().await
            },
        )
        .await
    }

    async fn prepare_with(
        &self,
        id: DiskId,
        parent: &Path,
        kind: StoreKind,
        ensure: impl AsyncFn(&Path) -> io::Result<Option<Identity>>,
        sync: impl AsyncFn(&Path) -> io::Result<()>,
    ) -> io::Result<()> {
        let shard = if kind == StoreKind::Paged {
            parent.parent().unwrap()
        } else {
            parent
        };
        let number = id.shard();
        let cached = self
            .shards
            .lock()
            .unwrap()
            .get(&number)
            .copied()
            .unwrap_or_default();
        let directory = ensure(shard).await?;
        let shard_durable = directory.is_some() && cached.directory == directory;
        if !shard_durable {
            // Seeing EEXIST only proves that mkdir ran, not that its parent
            // was synced. Concurrent misses may independently pay this sync.
            sync(shard.parent().unwrap()).await?;
            let mut shards = self.shards.lock().unwrap();
            let entry = shards.entry(number).or_default();
            if entry.directory != directory {
                *entry = Shard {
                    directory,
                    block: None,
                };
            }
        }
        if kind == StoreKind::Paged {
            let block = ensure(parent).await?.map(|identity| (id, identity));
            if !shard_durable || block.is_none() || cached.block != block {
                sync(shard).await?;
                let mut shards = self.shards.lock().unwrap();
                let entry = shards.entry(number).or_default();
                if directory.is_some() && entry.directory == directory {
                    entry.block = block;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn forget_block(&self, id: DiskId) {
        let mut shards = self.shards.lock().unwrap();
        if let Some(shard) = shards.get_mut(&id.shard()) {
            if shard.block.is_some_and(|(block, _)| block == id) {
                shard.block = None;
            }
        }
    }
}

fn tolerate_mkdir_race(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        result => result,
    }
}

fn identity(
    is_dir: bool,
    dev: u64,
    inode: u64,
    created: io::Result<SystemTime>,
) -> io::Result<Option<Identity>> {
    if !is_dir {
        return Err(io::Error::other("cache path is not a directory"));
    }
    // Without a birth time, inode reuse makes a cache hit ambiguous.
    Ok(created.ok().map(|created| Identity {
        dev,
        inode,
        created,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};

    const STORE: &str = "paged";
    const SHARD: &str = "paged/00";
    const BLOCK: &str = "paged/00/disk-0000000000000001.pages";

    fn observed(inode: u64) -> Option<Identity> {
        identity(true, 1, inode, Ok(SystemTime::UNIX_EPOCH)).unwrap()
    }

    #[tokio::test]
    async fn caches_only_successfully_synced_ancestor_links() {
        let cache = DirectorySync::default();
        let id = DiskId::from_raw(1).unwrap();
        let shard_inode = Cell::new(1);
        let block_inode = Cell::new(2);
        let synced = RefCell::new(Vec::new());
        let fail = Cell::new(Some(STORE));
        let prepare = async |cache: &DirectorySync| {
            cache
                .prepare_with(
                    id,
                    Path::new(BLOCK),
                    StoreKind::Paged,
                    async |path| {
                        Ok(observed(if path == Path::new(SHARD) {
                            shard_inode.get()
                        } else {
                            block_inode.get()
                        }))
                    },
                    async |path| {
                        synced.borrow_mut().push(path.to_owned());
                        if fail.get().is_some_and(|target| path == Path::new(target)) {
                            return Err(io::Error::other("injected sync failure"));
                        }
                        Ok(())
                    },
                )
                .await
        };
        let expect = |paths: &[&str]| {
            assert!(synced
                .take()
                .iter()
                .map(|path| path.as_path())
                .eq(paths.iter().map(Path::new)));
        };

        assert!(prepare(&cache).await.is_err());
        expect(&[STORE]);
        fail.set(Some(SHARD));
        assert!(prepare(&cache).await.is_err());
        expect(&[STORE, SHARD]);
        fail.set(None);
        prepare(&cache).await.unwrap();
        expect(&[SHARD]);
        prepare(&cache).await.unwrap();
        expect(&[]);

        cache.forget_block(id);
        prepare(&cache).await.unwrap();
        expect(&[SHARD]);
        block_inode.set(3);
        prepare(&cache).await.unwrap();
        expect(&[SHARD]);
        shard_inode.set(4);
        prepare(&cache).await.unwrap();
        expect(&[STORE, SHARD]);
        prepare(&DirectorySync::default()).await.unwrap();
        expect(&[STORE, SHARD]);
    }

    #[tokio::test]
    async fn observed_mkdir_does_not_certify_a_concurrent_fill() {
        let cache = DirectorySync::default();
        let id = DiskId::from_raw(1).unwrap();
        let first = cache.prepare_with(
            id,
            Path::new(BLOCK),
            StoreKind::Paged,
            async |_| Ok(observed(1)),
            async |path| {
                assert_eq!(path, Path::new(STORE));
                std::future::pending().await
            },
        );
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let synced = RefCell::new(Vec::new());
        cache
            .prepare_with(
                id,
                Path::new(BLOCK),
                StoreKind::Paged,
                async |_| Ok(observed(1)),
                async |path| {
                    synced.borrow_mut().push(path.to_owned());
                    Ok(())
                },
            )
            .await
            .unwrap();
        assert_eq!(synced.into_inner(), [Path::new(STORE), Path::new(SHARD)]);
    }
}
