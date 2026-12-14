//! One namespace/scope's whole-block and paged residency journal.
//! Data files are bracketed by durable intents and completions. Only the
//! shared engine owns journal framing, checkpoint publication and the I/O ring.
#[cfg(test)]
mod benchmark;
mod codec;
mod model;
pub(crate) mod paged_paths;
mod reconcile;
mod snapshot;
#[cfg(test)]
mod tests;

pub(crate) use crate::fs::storage_address::{DiskId, StoreKind};
#[cfg(test)]
pub(crate) use crate::index::access::take_page_rows_visited;
pub(crate) use crate::index::access::Operation;
use crate::{index::access::StoredBlock, page_access_store::CacheRootLock};
use codec::{Intent, Record};
#[cfg(feature = "fuzzing")]
pub use model::{fuzz_catalog_record, fuzz_catalog_recovery, fuzz_catalog_snapshot_record};
use model::{valid_store, LiveModel, State};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use talon_core::BlockId;
use talon_journal::{Ack, Handle, JournalService, Options, StreamOptions};

pub(crate) const DIRECTORY: &str = ".paged-catalog";
const TRANSACTIONS: usize = 1024;

pub(crate) fn transaction_budget() -> Arc<tokio::sync::Semaphore> {
    Arc::new(tokio::sync::Semaphore::new(TRANSACTIONS))
}

/// Business admission spans both journal records and data I/O. Engine admission
/// separately bounds encoded requests across all streams on this cache root.
pub(crate) struct Transaction {
    pub(crate) id: u64,
    pub(crate) disk_id: DiskId,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

pub(crate) struct Catalog {
    root: PathBuf,
    journal: Handle<State>,
    live: LiveModel,
    admission: Arc<tokio::sync::Semaphore>,
}

pub(crate) fn service(lock: Arc<CacheRootLock>) -> anyhow::Result<Arc<JournalService>> {
    let options = Options::default();
    #[cfg(test)]
    let options = Options {
        require_native: std::env::var_os("TALON_CATALOG_REQUIRE_URING").is_some(),
        ..options
    };
    Ok(JournalService::open(lock.root.clone(), lock, options)?)
}

impl Catalog {
    #[cfg(test)]
    pub(crate) fn open(lock: Arc<CacheRootLock>) -> anyhow::Result<Arc<Self>> {
        let service = service(lock)?;
        Self::with_service(&service, service.root(), transaction_budget(), None)
    }

    #[cfg(test)]
    pub(crate) fn with_service(
        service: &Arc<JournalService>,
        root: &Path,
        admission: Arc<tokio::sync::Semaphore>,
        maintenance: Option<Arc<dyn talon_journal::Maintenance>>,
    ) -> anyhow::Result<Arc<Self>> {
        let catalog = Self::open_deferred(service, root, admission, maintenance)?;
        catalog.start_checkpoints();
        Ok(catalog)
    }

    pub(crate) fn open_deferred(
        service: &Arc<JournalService>,
        root: &Path,
        admission: Arc<tokio::sync::Semaphore>,
        maintenance: Option<Arc<dyn talon_journal::Maintenance>>,
    ) -> anyhow::Result<Arc<Self>> {
        let root = root.canonicalize()?;
        let relative = root.strip_prefix(service.root())?.join(DIRECTORY);
        let state = State::default();
        let live = state.live.clone();
        let journal = service.open_stream_with_maintenance(
            relative,
            state,
            StreamOptions {
                defer_checkpoints: true,
                ..StreamOptions::default()
            },
            maintenance,
        )?;
        let catalog = Arc::new(Self {
            root,
            journal,
            live,
            admission,
        });
        catalog.reconcile()?;
        Ok(catalog)
    }

    pub(crate) fn store_path(&self, path: &Path) -> anyhow::Result<String> {
        let path = path
            .strip_prefix(&self.root)?
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("non-UTF8 cache path"))?
            .to_owned();
        anyhow::ensure!(valid_store(&path), "invalid catalog path");
        Ok(path)
    }

    pub(crate) fn poison(&self) {
        self.journal.poison();
    }

    pub(crate) fn recover(&self, path: &str) -> anyhow::Result<Option<Vec<StoredBlock>>> {
        let path = path.to_owned();
        Ok(self
            .journal
            .query_blocking(move |state| state.entries(&path).map_err(std::io::Error::other))?)
    }

    pub(crate) fn registered(&self, path: &str, page_size: u32) -> anyhow::Result<bool> {
        let path = path.to_owned();
        Ok(self
            .journal
            .query_blocking(move |state| match state.stores.get(&path) {
                None => Ok(false),
                Some(store) if store.page_size == page_size => Ok(true),
                Some(_) => Err(crate::cache_reset::incompatible(
                    "catalog page geometry changed",
                )),
            })?)
    }

    pub(crate) fn register(&self, path: &str, page_size: u32) -> anyhow::Result<()> {
        let record = if page_size == 0 {
            Record::WholeStore {
                path: path.into(),
                page_size,
            }
        } else {
            Record::PagedStore {
                path: path.into(),
                page_size,
            }
        };
        futures::executor::block_on(tokio::task::unconstrained(
            self.journal.append(record, Ack::Durable),
        ))?;
        Ok(())
    }

    pub(crate) async fn begin(
        &self,
        store: &str,
        block: &BlockId,
        operation: Operation,
    ) -> anyhow::Result<Transaction> {
        let permit = self.admission.clone().acquire_owned().await?;
        let (id, disk_id) = self
            .journal
            .append_with(
                Record::Begin {
                    intent: Intent {
                        store: store.into(),
                        block: block.clone(),
                        operation,
                        shard: Some(crate::fs::storage_address::disk_shard(block) as u8),
                        disk_id: None,
                    },
                },
                |state, id| {
                    let disk_id = state
                        .live
                        .pending
                        .read()
                        .unwrap()
                        .get(id)
                        .expect("applied catalog intent")
                        .disk_id
                        .expect("applied Begin has a disk ID");
                    move || (id, disk_id)
                },
            )
            .await?;
        Ok(Transaction {
            id,
            disk_id,
            _permit: permit,
        })
    }

    pub(crate) fn startup_index(
        &self,
        page_size: u32,
    ) -> std::io::Result<(
        Arc<crate::BlockIndex>,
        crate::index::access::PagedAccessRecovery,
    )> {
        let index = Arc::new(crate::BlockIndex::from_catalog(self.live.directory.clone()));
        let pages = index.attach_catalog_runtime(page_size)?;
        Ok((index, pages))
    }

    #[cfg(test)]
    pub(crate) fn index(&self, page_size: u32) -> crate::BlockIndex {
        self.live.index(page_size)
    }

    pub(crate) fn publishes_to(&self, index: &crate::BlockIndex) -> bool {
        index.shares_directory(&self.live.directory)
    }

    pub(crate) fn disk_id(&self, store: &str, block: &BlockId) -> std::io::Result<Option<DiskId>> {
        Ok(StoreKind::from_path(store).and_then(|kind| self.live.disk_id(kind, block)))
    }

    // The standalone store holds its file gate across this lookup. A failed
    // durable intent keeps its old address hidden until startup reconciliation.
    pub(crate) fn standalone_whole_disk_id(&self, block: &BlockId) -> Option<DiskId> {
        let pending = self.live.pending.read().unwrap();
        if pending.contains_whole(block) {
            return None;
        }
        self.live.disk_id(StoreKind::Whole, block)
    }

    pub(crate) async fn complete(
        &self,
        transaction: Transaction,
        allocated: u64,
    ) -> anyhow::Result<()> {
        self.journal
            .append(
                Record::Complete {
                    transaction: transaction.id,
                    allocated,
                },
                Ack::Durable,
            )
            .await?;
        Ok(())
    }

    pub(crate) fn start_checkpoints(&self) {
        self.journal.start_checkpoints();
    }

    pub(crate) fn stop_checkpoints(&self) {
        self.journal.stop_checkpoints();
    }

    #[cfg(any(test, feature = "fuzzing"))]
    pub(crate) async fn checkpoint(&self) -> anyhow::Result<()> {
        Ok(self.journal.checkpoint().await?)
    }

    #[cfg(feature = "fuzzing")]
    pub(crate) fn page_checksum(&self, block: &BlockId, page: u32) -> Option<u64> {
        let directory = self.live.directory.read().unwrap();
        let checksum = directory
            .store_geometry(StoreKind::Paged, block)?
            .pages_with_checksums_after(page.checked_sub(1))
            .find(|(p, _, _)| *p == page)
            .and_then(|(_, _, checksum)| checksum);
        checksum
    }

    pub(crate) async fn pages(&self, store: &str, block: &BlockId) -> anyhow::Result<Vec<u32>> {
        let Some(kind) = StoreKind::from_path(store) else {
            return Ok(Vec::new());
        };
        let directory = self.live.directory.read().unwrap();
        Ok(directory
            .store_geometry(kind, block)
            .map(|geometry| geometry.pages_after(None).map(|(page, _)| page).collect())
            .unwrap_or_default())
    }
}
