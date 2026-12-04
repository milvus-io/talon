//! File-cache residency state and codec; the shared journal owns ordering and I/O.
use super::{
    codec,
    rows::{BlockRows, Geometry},
    snapshot, DiskId, StoreKind,
};
use crate::block_key::{BlockIdentity, BlockKey};
use crate::{
    index::{Directory, StoredBlock, StoredMeta},
    page_table::PageMap,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    io,
    path::Path,
    sync::{Arc, RwLock},
};
use talon_core::{BlockForm, BlockId, PageIndex, PresentBitmap};
use talon_journal::Machine;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Block {
    pub id: BlockKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_id: Option<DiskId>,
    pub len: u64,
    pub pages: PageMap<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Operation {
    Put { page: u32, len: u64 },
    PutWhole { len: u64 },
    DeletePage { page: u32 },
    DeleteBlock,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Intent {
    pub store: String,
    pub block: BlockId,
    pub operation: Operation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard: Option<u8>,
    // A live Begin derives this from the catalog. A pending snapshot retains
    // the address even if the Begin that first allocated it was compacted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_id: Option<DiskId>,
}

/// Domain records contain no physical journal framing or checkpoint generation.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) enum Record {
    WholeStore { path: String, page_size: u32 },
    PagedStore { path: String, page_size: u32 },
    Begin { intent: Intent },
    Complete { transaction: u64, allocated: u64 },
    Resolve { transaction: u64 },
}

#[derive(Default)]
pub(super) struct Store {
    /// Zero denotes whole blocks, represented by one allocation at index zero.
    pub(super) page_size: u32,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) stores: BTreeMap<String, Store>,
    pub(super) live: LiveModel,
    snapshot_restore: Option<SnapshotRestore>,
}

#[derive(Clone, Default)]
pub(super) struct LiveModel {
    pub(super) directory: Arc<RwLock<Directory>>,
    pub(super) pending: Arc<RwLock<PendingIntents>>,
}

#[derive(Default)]
pub(super) struct PendingIntents {
    transactions: BTreeMap<u64, Arc<Intent>>,
    whole: HashMap<BlockId, BTreeMap<Option<u32>, u64>>,
    paged: HashMap<BlockId, BTreeMap<Option<u32>, u64>>,
}

impl Operation {
    fn page(&self) -> Option<u32> {
        match *self {
            Self::Put { page, .. } | Self::DeletePage { page } => Some(page),
            Self::PutWhole { .. } | Self::DeleteBlock => None,
        }
    }
}

impl PendingIntents {
    pub(super) fn get(&self, transaction: u64) -> Option<Arc<Intent>> {
        self.transactions.get(&transaction).cloned()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.transactions.is_empty()
    }

    pub(super) fn snapshot(&self) -> Vec<(u64, Arc<Intent>)> {
        self.transactions
            .iter()
            .map(|(&id, intent)| (id, intent.clone()))
            .collect()
    }

    pub(super) fn checkpoint_intents(&self) -> impl ExactSizeIterator<Item = (u64, Intent)> + '_ {
        self.transactions
            .iter()
            .map(|(&id, intent)| (id, (**intent).clone()))
    }

    fn validate_new(&self, transaction: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            transaction > 0 && !self.transactions.contains_key(&transaction),
            "invalid catalog transaction"
        );
        Ok(())
    }

    pub(super) fn contains_whole(&self, block: &BlockId) -> bool {
        self.whole.contains_key(block)
    }

    fn sibling_address(&self, kind: StoreKind, intent: &Intent) -> anyhow::Result<Option<DiskId>> {
        let blocks = match kind {
            StoreKind::Whole => &self.whole,
            StoreKind::Paged => &self.paged,
        };
        let Some(operations) = blocks.get(&intent.block) else {
            return Ok(None);
        };
        let (&first, &transaction) = operations.first_key_value().expect("active block");
        let page = intent.operation.page();
        anyhow::ensure!(
            first.is_some() && page.is_some() && !operations.contains_key(&page),
            "overlapping catalog mutation: caller must hold the page/block gate"
        );
        Ok(self.transactions[&transaction].disk_id)
    }

    fn insert(&mut self, transaction: u64, kind: StoreKind, intent: Intent) {
        let blocks = match kind {
            StoreKind::Whole => &mut self.whole,
            StoreKind::Paged => &mut self.paged,
        };
        blocks
            .entry(intent.block.clone())
            .or_default()
            .insert(intent.operation.page(), transaction);
        self.transactions.insert(transaction, Arc::new(intent));
    }

    fn remove(&mut self, transaction: u64, kind: StoreKind, intent: &Intent) {
        self.transactions.remove(&transaction);
        let blocks = match kind {
            StoreKind::Whole => &mut self.whole,
            StoreKind::Paged => &mut self.paged,
        };
        let operations = blocks.get_mut(&intent.block).expect("active block");
        operations.remove(&intent.operation.page());
        if operations.is_empty() {
            blocks.remove(&intent.block);
        }
    }
}

impl LiveModel {
    #[cfg(test)]
    pub(super) fn index(&self, page_size: u32) -> crate::BlockIndex {
        self.directory.write().unwrap().attach(page_size);
        crate::BlockIndex::from_catalog(self.directory.clone())
    }

    pub(super) fn disk_id(&self, kind: StoreKind, id: &BlockId) -> Option<DiskId> {
        self.directory
            .read()
            .unwrap()
            .store_geometry(kind, id)?
            .disk_id()
    }
}

impl State {
    fn finish(&mut self, transaction: u64, allocated: Option<u64>) -> anyhow::Result<()> {
        // The journal serializes record application and snapshot capture.
        // Keep the intent visible to standalone reads until residency changes.
        let intent = self
            .live
            .pending
            .read()
            .unwrap()
            .get(transaction)
            .ok_or_else(|| anyhow::anyhow!("unknown catalog transaction"))?;
        let kind = StoreKind::from_path(&intent.store).expect("validated store");
        self.live.directory.write().unwrap().apply(
            &intent.block,
            kind,
            &intent.operation,
            intent.disk_id,
            allocated,
        );
        self.live
            .pending
            .write()
            .unwrap()
            .remove(transaction, kind, &intent);
        Ok(())
    }

    fn apply_record(&mut self, lsn: u64, record: Record) -> anyhow::Result<()> {
        let paged_format = matches!(record, Record::PagedStore { .. });
        match record {
            Record::WholeStore { path, page_size } | Record::PagedStore { path, page_size } => {
                anyhow::ensure!(
                    paged_format == (page_size > 0),
                    "invalid catalog store format"
                );
                anyhow::ensure!(
                    valid_store(&path)
                        && (Path::new(&path).file_name().unwrap() == "whole") == (page_size == 0),
                    "invalid catalog store"
                );
                if let Some(store) = self.stores.get(&path) {
                    anyhow::ensure!(store.page_size == page_size, "catalog geometry changed");
                }
                let store = self.stores.entry(path).or_default();
                store.page_size = page_size;
            }
            Record::Begin { mut intent } => {
                let store = self
                    .stores
                    .get(&intent.store)
                    .ok_or_else(|| anyhow::anyhow!("unknown catalog store"))?;
                if let Operation::Put { page, len } = intent.operation {
                    anyhow::ensure!(
                        store.page_size > 0
                            && page < intent.block.page_count(store.page_size)
                            && len <= u64::from(intent.block.block_size),
                        "invalid page intent"
                    );
                }
                if let Operation::PutWhole { len } = intent.operation {
                    anyhow::ensure!(
                        store.page_size == 0 && len <= u64::from(intent.block.block_size),
                        "invalid whole block intent"
                    );
                }
                if let Operation::DeletePage { page } = intent.operation {
                    anyhow::ensure!(
                        store.page_size > 0 && page < intent.block.page_count(store.page_size),
                        "invalid delete page"
                    );
                }
                let kind = StoreKind::from_path(&intent.store).expect("validated store");
                let resident = self.live.disk_id(kind, &intent.block);
                let mut pending = self.live.pending.write().unwrap();
                pending.validate_new(lsn)?;
                let disk_id = resident.or(pending.sibling_address(kind, &intent)?);
                if let Some(restored) = intent.disk_id {
                    anyhow::ensure!(
                        (1..=lsn).contains(&restored.sequence())
                            && disk_id.map_or(true, |id| id == restored),
                        "inconsistent pending disk ID"
                    );
                }
                intent.disk_id = Some(match disk_id.or(intent.disk_id) {
                    Some(id) => id,
                    None => DiskId::new(
                        lsn,
                        intent
                            .shard
                            .ok_or_else(|| anyhow::anyhow!("missing block shard"))?,
                    )?,
                });
                pending.insert(lsn, kind, intent);
            }
            Record::Resolve { transaction } => self.finish(transaction, None)?,
            Record::Complete {
                transaction,
                allocated,
            } => self.finish(transaction, Some(allocated))?,
        }
        Ok(())
    }

    pub(super) fn entries(&self, path: &str) -> anyhow::Result<Option<Vec<StoredBlock>>> {
        self.entries_with_threads(path, crate::recovery::workers())
    }

    pub(super) fn entries_with_threads(
        &self,
        path: &str,
        threads: usize,
    ) -> anyhow::Result<Option<Vec<StoredBlock>>> {
        let Some(store) = self.stores.get(path) else {
            return Ok(None);
        };
        let directory = self.live.directory.read().unwrap();
        let kind = StoreKind::from_path(path).expect("registered store");
        let blocks: Vec<_> = directory
            .rows
            .iter()
            .filter_map(|(handle, b)| {
                let geometry = directory.rows.geometry(handle, kind)?;
                geometry.is_persisted().then_some((&b.id, geometry))
            })
            .collect();
        Ok(Some(crate::recovery::map(blocks, threads, |(id, b)| {
            if store.page_size == 0 {
                return StoredBlock {
                    meta: StoredMeta {
                        id: id.clone(),
                        disk_id: b.disk_id(),
                        len: b.len(),
                        form: BlockForm::Whole,
                    },
                    allocated: vec![(None, b.pages_after(None).next().unwrap().1)],
                };
            }
            let mut present = PresentBitmap::new(id.view().page_count(store.page_size));
            let mut allocated = Vec::with_capacity(b.page_count());
            for (page, bytes) in b.pages_after(None) {
                present.set(PageIndex(page));
                allocated.push((Some(PageIndex(page)), bytes));
            }
            StoredBlock {
                meta: StoredMeta {
                    id: id.clone(),
                    disk_id: b.disk_id(),
                    len: b.len(),
                    form: BlockForm::Paged {
                        page_size: store.page_size,
                        present,
                    },
                },
                allocated,
            }
        })))
    }
}

pub(super) fn valid_store(path: &str) -> bool {
    StoreKind::from_path(path).is_some()
}

#[derive(Serialize, Deserialize)]
pub(super) enum SnapshotRecord {
    #[serde(skip)]
    Binary(snapshot::Record),
    WholeStore {
        path: String,
        page_size: u32,
    },
    PagedStore {
        path: String,
        page_size: u32,
    },
    Block {
        store: String,
        block: Block,
        // Older snapshots contain one complete block without this field.
        #[serde(default)]
        continuation: bool,
    },
    Pending {
        transaction: u64,
        intent: Intent,
    },
}

#[derive(Default)]
struct SnapshotRestore {
    blocks: u64,
    pending: u64,
    previous: Option<(u32, StoreKind)>,
    last_transaction: u64,
}

pub(super) fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

fn restore_block(
    rows: &mut BlockRows,
    store: (StoreKind, u32),
    id: BlockKey,
    extent: (Option<DiskId>, u64),
    continuation: bool,
    mut pages: impl Iterator<Item = (u32, u64)>,
) -> io::Result<u32> {
    let (kind, page_size) = store;
    let (disk_id, len) = extent;
    let (first, bytes) = pages
        .next()
        .ok_or_else(|| invalid("empty snapshot block"))?;
    if disk_id.and_then(|id| DiskId::from_raw(id.raw())).is_none()
        || len > u64::from(id.view().block_size)
        || (page_size == 0 && continuation)
    {
        return Err(invalid("invalid snapshot block"));
    }
    let handle = rows.handle(&id);
    let geometry = handle.and_then(|handle| rows.geometry_mut(handle, kind));
    if continuation {
        let previous = geometry.ok_or_else(|| invalid("snapshot continuation without block"))?;
        if previous.len() != len || previous.disk_id() != disk_id || previous.last_page() >= first {
            return Err(invalid("invalid/duplicate snapshot page chunk"));
        }
        for (page, bytes) in std::iter::once((first, bytes)).chain(pages) {
            previous.put(len, page, bytes, None);
        }
        return Ok(handle.unwrap());
    }
    if geometry.is_some() {
        return Err(invalid("duplicate snapshot block"));
    }
    let mut geometry = Geometry::new(kind, disk_id, len, first, bytes);
    for (page, bytes) in pages {
        geometry.put(len, page, bytes, None);
    }
    let handle = handle.unwrap_or_else(|| rows.get_or_insert(id));
    rows.put(handle, geometry);
    Ok(handle)
}

impl State {
    fn restore_binary(&mut self, record: snapshot::Record) -> io::Result<()> {
        match record {
            snapshot::Record::Header(header) => {
                if self.snapshot_restore.is_some() || !self.stores.is_empty() {
                    return Err(invalid("catalog snapshot header order"));
                }
                if header.whole {
                    self.stores.insert("whole".into(), Store { page_size: 0 });
                }
                if header.page_size != 0 {
                    self.stores.insert(
                        "paged".into(),
                        Store {
                            page_size: header.page_size,
                        },
                    );
                }
                if self.stores.is_empty() && (header.blocks != 0 || header.pending != 0) {
                    return Err(invalid("catalog snapshot entries without a store"));
                }
                // The header is untrusted until all frames have been read. Limit
                // speculative allocation; larger directories grow from actual rows.
                self.live
                    .directory
                    .write()
                    .unwrap()
                    .rows
                    .reserve(header.blocks.min(1 << 20) as usize);
                self.snapshot_restore = Some(SnapshotRestore {
                    blocks: header.blocks,
                    pending: header.pending,
                    ..SnapshotRestore::default()
                });
                Ok(())
            }
            snapshot::Record::Rows(batch) => {
                let restore = self
                    .snapshot_restore
                    .as_mut()
                    .ok_or_else(|| invalid("missing catalog snapshot header"))?;
                if restore.last_transaction != 0 {
                    return Err(invalid("catalog snapshot rows after pending intents"));
                }
                let mut directory = self.live.directory.write().unwrap();
                let rows = &mut directory.rows;
                for row in batch {
                    let page_size = self
                        .stores
                        .get(row.kind.path())
                        .ok_or_else(|| invalid("unknown snapshot store"))?
                        .page_size;
                    if row.continuation {
                        if !restore.previous.is_some_and(|(handle, kind)| {
                            kind == row.kind
                                && rows
                                    .at(handle as usize - 1)
                                    .is_some_and(|previous| previous.id == row.id)
                        }) {
                            return Err(invalid("catalog snapshot continuation order"));
                        }
                    } else {
                        restore.blocks = restore
                            .blocks
                            .checked_sub(1)
                            .ok_or_else(|| invalid("catalog snapshot block count"))?;
                    }
                    if if page_size == 0 {
                        row.pages.len() != 1 || row.pages[0].0 != 0
                    } else {
                        row.pages.last().unwrap().0 >= row.id.view().page_count(page_size)
                    } {
                        return Err(invalid("invalid snapshot block page geometry"));
                    }
                    let kind = row.kind;
                    let handle = restore_block(
                        rows,
                        (kind, page_size),
                        row.id,
                        (Some(row.disk_id), row.len),
                        row.continuation,
                        row.pages.into_iter(),
                    )?;
                    restore.previous = Some((handle, kind));
                }
                Ok(())
            }
            snapshot::Record::Pending(transaction, intent) => {
                let restore = self
                    .snapshot_restore
                    .as_mut()
                    .ok_or_else(|| invalid("missing catalog snapshot header"))?;
                if restore.blocks != 0
                    || restore.pending == 0
                    || transaction <= restore.last_transaction
                {
                    return Err(invalid("catalog snapshot pending order or count"));
                }
                restore.pending -= 1;
                restore.last_transaction = transaction;
                self.restore_pending(transaction, intent)
            }
        }
    }

    fn restore_pending(&mut self, transaction: u64, intent: Intent) -> io::Result<()> {
        if intent.disk_id.is_none() {
            return Err(invalid("missing pending disk ID"));
        }
        self.apply(transaction, Record::Begin { intent })
    }
}

impl Machine for State {
    const APPLY_AFTER_SYNC: bool = true;

    type Record = Record;
    type SnapshotRecord = SnapshotRecord;
    type Snapshot = snapshot::Snapshot;

    fn encoded_len(record: &Record) -> io::Result<usize> {
        Ok(record.binary_len())
    }

    fn encode(record: &Record) -> io::Result<Bytes> {
        Ok(record.encode_binary())
    }

    fn decode(bytes: &[u8]) -> io::Result<Record> {
        if codec::legacy(bytes) {
            serde_json::from_slice(bytes).map_err(invalid)
        } else {
            Record::decode_binary(bytes)
        }
    }

    fn apply(&mut self, lsn: u64, record: Record) -> io::Result<()> {
        self.apply_record(lsn, record)
            .map_err(|e| invalid(e.to_string()))
    }

    fn snapshot(&self) -> io::Result<Self::Snapshot> {
        Ok(snapshot::Snapshot::new(self))
    }

    fn decode_snapshot(bytes: &[u8]) -> io::Result<SnapshotRecord> {
        if codec::legacy(bytes) {
            serde_json::from_slice(bytes).map_err(invalid)
        } else {
            snapshot::decode(bytes).map(SnapshotRecord::Binary)
        }
    }

    fn restore(&mut self, record: SnapshotRecord) -> io::Result<()> {
        if let SnapshotRecord::Binary(record) = record {
            return self.restore_binary(record);
        }
        if self.snapshot_restore.is_some() {
            return Err(invalid("mixed catalog snapshot formats"));
        }
        match record {
            SnapshotRecord::Binary(_) => unreachable!(),
            SnapshotRecord::WholeStore { path, page_size } => {
                if self.stores.contains_key(&path) {
                    return Err(invalid("duplicate snapshot store"));
                }
                self.apply(0, Record::WholeStore { path, page_size })
            }
            SnapshotRecord::PagedStore { path, page_size } => {
                if self.stores.contains_key(&path) {
                    return Err(invalid("duplicate snapshot store"));
                }
                self.apply(0, Record::PagedStore { path, page_size })
            }
            SnapshotRecord::Block {
                store: path,
                block,
                continuation,
            } => {
                let page_size = self
                    .stores
                    .get(&path)
                    .ok_or_else(|| invalid("unknown snapshot store"))?
                    .page_size;
                if block.pages.is_empty()
                    || if page_size == 0 {
                        block.pages.len() != 1 || !block.pages.contains_key(&0)
                    } else {
                        block
                            .pages
                            .keys()
                            .any(|page| *page >= block.id.view().page_count(page_size))
                    }
                {
                    return Err(invalid("invalid snapshot block page geometry"));
                }
                let kind = StoreKind::from_path(&path).expect("registered store");
                let mut directory = self.live.directory.write().unwrap();
                restore_block(
                    &mut directory.rows,
                    (kind, page_size),
                    block.id,
                    (block.disk_id, block.len),
                    continuation,
                    block.pages.into_iter(),
                )
                .map(|_| ())
            }
            SnapshotRecord::Pending {
                transaction,
                intent,
            } => self.restore_pending(transaction, intent),
        }
    }

    fn finish_snapshot_restore(&mut self) -> io::Result<()> {
        if self
            .snapshot_restore
            .take()
            .is_some_and(|restore| restore.blocks != 0 || restore.pending != 0)
        {
            return Err(invalid("catalog snapshot record count mismatch"));
        }
        Ok(())
    }
}
