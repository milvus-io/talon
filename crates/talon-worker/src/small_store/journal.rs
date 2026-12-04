//! Small-store state machine adapter. All log I/O, queues, snapshots and replay
//! belong to talon-journal; this module owns only segment recovery semantics.
mod model;
mod snapshot;
#[cfg(test)]
mod tests;
use super::access::{DiskState, Flush, Persistence};
use super::catalog::{LiveCatalog, Recovery, RelocationActivity};
use super::StagedSegment;
use super::{directory::Directory, CacheUnit};
use super::{format, invalid};
use crate::background::BackgroundBudget;
pub(super) use crate::residency::packed::{
    records::Record,
    segments::{Event, Model, SegmentMeta},
};
use bytes::Bytes;
use model::JournalMachine;
use std::{
    collections::{BTreeMap, HashMap},
    io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use talon_journal::{Ack, Handle, JournalService, Options, StreamOptions};
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

#[cfg(test)]
#[derive(Default)]
pub(super) struct TestControl {
    pub fail: std::sync::atomic::AtomicBool,
    pub fail_access_sync: std::sync::atomic::AtomicBool,
    pub fail_delta_group: std::sync::atomic::AtomicUsize,
    pub check_relocation_drop: std::sync::atomic::AtomicBool,
    pub access_pause: std::sync::Mutex<Option<Arc<super::tests::AppendPause>>>,
}
#[cfg(test)]
impl TestControl {
    pub(super) async fn pause_access_flush(&self) {
        super::SegmentStore::pause_compaction(&self.access_pause).await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Relocation {
    Untracked,
    Tracked,
    AwaitingRepair,
}

impl Relocation {
    pub(super) fn allows(self, records: usize) -> bool {
        records == 0 || self != Self::AwaitingRepair
    }
}

pub(super) struct RelocationPermit<'a> {
    journal: &'a Journal,
    _generation: RwLockReadGuard<'a, ()>,
}

impl<'a> RelocationPermit<'a> {
    pub(super) fn is_appendable(&self) -> bool {
        self.journal.access.relocation_appendable()
    }

    /// Activate only after the destination data and directory are durable.
    pub(super) fn activate(self, source: u64) -> ActiveRelocation<'a> {
        let activity = self.journal.catalog.begin_relocation(source);
        #[cfg(test)]
        let activity = {
            let mut activity = activity;
            let journal = self.journal;
            if journal
                .control
                .check_relocation_drop
                .load(Ordering::Relaxed)
            {
                activity.observe_drop(move || {
                    assert!(!journal.catalog.is_relocating(source));
                    assert!(!journal.access_generation_idle());
                    journal
                        .control
                        .check_relocation_drop
                        .store(false, Ordering::Relaxed);
                });
            }
            activity
        };
        ActiveRelocation {
            _activity: activity,
            permit: self,
            source,
        }
    }
}

pub(super) struct ActiveRelocation<'a> {
    // Clear catalog activity before releasing the generation to full snapshots.
    _activity: RelocationActivity<'a>,
    permit: RelocationPermit<'a>,
    source: u64,
}

impl ActiveRelocation<'_> {
    pub(super) async fn persist(&self, copy: &StagedSegment) -> io::Result<bool> {
        let journal = self.permit.journal;
        journal
            .access
            .persist_relocation(
                &journal.catalog,
                self.source,
                copy,
                #[cfg(test)]
                &journal.control,
            )
            .await
    }
}

struct FullCheckpoint<'a> {
    journal: &'a Journal,
    _generation: RwLockWriteGuard<'a, ()>,
}

impl FullCheckpoint<'_> {
    async fn publish(self, budget: Option<&BackgroundBudget>, flush: Flush<'_>) -> io::Result<()> {
        self.journal
            .access
            .checkpoint_compact_snapshot(
                &self.journal.catalog,
                budget,
                flush,
                #[cfg(test)]
                &self.journal.control,
            )
            .await
    }
}

pub(super) struct Journal {
    root: PathBuf,
    handle: Handle<JournalMachine>,
    catalog: LiveCatalog,
    pub(super) readers: Arc<tokio::sync::RwLock<()>>,
    access: Persistence,
    access_generation: RwLock<()>,
    pub(super) next: Arc<AtomicU64>,
    #[cfg(test)]
    pub(super) control: Arc<TestControl>,
}
impl Journal {
    #[cfg(test)]
    pub(super) fn catalog(&self) -> &LiveCatalog {
        &self.catalog
    }

    pub(super) fn share_catalog(&self) -> LiveCatalog {
        self.catalog.clone()
    }

    pub(super) fn directory(&self, slot: usize) -> Directory {
        self.catalog.directory(slot)
    }

    pub(super) fn begin_catalog_recovery(&self) -> Recovery<'_> {
        self.catalog.begin_recovery()
    }

    pub(super) fn metadata_allocated_bytes(&self) -> u64 {
        self.allocated() + self.access.allocated_bytes()
    }

    pub(super) fn relocation(&self) -> Relocation {
        if !self.catalog.has_recency() {
            Relocation::Untracked
        } else if self.access.relocation_appendable() {
            Relocation::Tracked
        } else {
            Relocation::AwaitingRepair
        }
    }

    pub(super) fn relocation_bytes(&self, rows: usize) -> usize {
        self.access.relocation_bytes(rows)
    }

    /// All streams and checkpoints share the same access-log generation.
    /// When compaction relocates a nonempty source with tracked access times,
    /// it holds the read guard through Replace so the new addresses and their
    /// persisted access times belong to the same generation.
    pub(super) async fn admit_relocation(
        &self,
        estimated_bytes: usize,
        rows: usize,
        budget: Option<&BackgroundBudget>,
    ) -> RelocationPermit<'_> {
        let mut generation = self.access_generation.read().await;
        if let Some(budget) = budget.filter(|_| estimated_bytes == 0 && self.access.has_base()) {
            let bytes = self.access.relocation_bytes(rows);
            drop(generation);
            budget.bytes(bytes).await;
            generation = self.access_generation.read().await;
        }
        RelocationPermit {
            journal: self,
            _generation: generation,
        }
    }

    pub(super) async fn checkpoint_compact_access(
        &self,
        budget: Option<&BackgroundBudget>,
        flush: Flush<'_>,
    ) -> io::Result<()> {
        let full = self.access.state().needs_full();
        let checkpoint = if full && flush.allows_full() {
            Some(FullCheckpoint {
                journal: self,
                _generation: flush.wait(self.access_generation.write()).await?,
            })
        } else {
            None
        };
        // Retain the durable log end if a flush stops after sampling dirty rows.
        self.access.checkpoint_interrupted();
        if let Some(checkpoint) = checkpoint {
            checkpoint.publish(budget, flush).await
        } else if full {
            Ok(())
        } else {
            self.access
                .checkpoint_compact_delta(
                    &self.catalog,
                    budget,
                    flush,
                    #[cfg(test)]
                    &self.control,
                )
                .await
        }
    }

    pub(super) async fn finish_access_checkpoint(
        &self,
        flush: Flush<'_>,
        result: io::Result<()>,
    ) -> io::Result<()> {
        self.access.refresh_after_checkpoint(flush, result).await
    }

    pub(super) fn restore_compact_access<R: io::Read>(
        &self,
        open_log: impl FnOnce(&Path) -> io::Result<Option<R>>,
    ) {
        self.access.restore_compact_access(&self.catalog, open_log);
    }

    pub(super) fn restore_keyed_access(
        &self,
        apply_ages: impl FnOnce(HashMap<CacheUnit, u64>) -> io::Result<bool>,
    ) -> io::Result<()> {
        self.access.restore_keyed_access(apply_ages)
    }

    pub(super) fn prepare_keyed_checkpoint(
        &self,
        take_overflow: impl FnOnce() -> bool,
    ) -> (DiskState, bool) {
        let state = self.access.state();
        let full = take_overflow() || state.needs_full();
        // An interrupted flush may have consumed dirty state.
        self.access.checkpoint_interrupted();
        (state, full)
    }

    pub(super) async fn write_keyed_checkpoint(
        &self,
        state: DiskState,
        full: bool,
        bytes: Bytes,
        budget: Option<&BackgroundBudget>,
        flush: Flush<'_>,
    ) -> io::Result<()> {
        self.access
            .write_keyed_checkpoint(state, full, bytes, budget, flush)
            .await
    }

    pub fn open(
        root: PathBuf,
        lease: Option<Arc<crate::page_access_store::CacheRootLock>>,
        maintenance: Option<Arc<crate::background::BackgroundBudget>>,
    ) -> io::Result<(Arc<Self>, Model)> {
        reject_legacy(&root)?;
        let keepalive: Arc<dyn Send + Sync> = match lease {
            Some(lease) => lease,
            None => Arc::new(()),
        };
        let service = JournalService::open(root.clone(), keepalive, Options::default())?;
        Self::open_with_service(root, &service, PathBuf::from("metadata"), maintenance)
    }
    pub fn open_shared(
        root: PathBuf,
        service: &Arc<JournalService>,
        maintenance: Option<Arc<crate::background::BackgroundBudget>>,
    ) -> io::Result<(Arc<Self>, Model)> {
        reject_legacy(&root)?;
        std::fs::create_dir_all(&root)?;
        let root = root.canonicalize()?;
        let relative = root
            .join("metadata")
            .strip_prefix(service.root())
            .map_err(|_| invalid("small store outside journal cache root"))?
            .to_owned();
        Self::open_with_service(root, service, relative, maintenance)
    }
    fn open_with_service(
        root: PathBuf,
        service: &Arc<JournalService>,
        relative_metadata: PathBuf,
        maintenance: Option<Arc<crate::background::BackgroundBudget>>,
    ) -> io::Result<(Arc<Self>, Model)> {
        reject_legacy(&root)?;
        std::fs::create_dir_all(root.join("data"))?;
        std::fs::File::open(root.join("data"))?.sync_all()?;
        std::fs::File::open(&root)?.sync_all()?;
        let replay_started = std::time::Instant::now();
        let shared = LiveCatalog::for_replay();
        let handle = service.open_stream_with_maintenance(
            relative_metadata,
            JournalMachine::new(shared.clone()),
            StreamOptions {
                defer_checkpoints: true,
                ..StreamOptions::default()
            },
            maintenance.map(|budget| budget as Arc<dyn talon_journal::Maintenance>),
        )?;
        let replay_ms = replay_started.elapsed().as_secs_f64() * 1000.0;
        let clone_started = std::time::Instant::now();
        let model = shared.recovered_model();
        let clone_ms = clone_started.elapsed().as_secs_f64() * 1000.0;
        tracing::info!(root = %root.display(), segments = model.segments.len(),
            replay_ms, clone_ms, "small journal model restored");
        let next = Arc::new(AtomicU64::new(model.next.max(1)));
        let access = Persistence::new(root.clone())?;
        Ok((
            Arc::new(Self {
                root,
                handle,
                catalog: shared,
                readers: Arc::default(),
                access,
                access_generation: Default::default(),
                next,
                #[cfg(test)]
                control: Default::default(),
            }),
            model,
        ))
    }

    /// Called only after all recoverable payloads and identities have been validated
    /// and their locators constructed. Never delete orphan data on that failure.
    pub(super) fn finish_recovery(&self, model: &Model) -> io::Result<BTreeMap<u64, u64>> {
        let root = &self.root;
        let handle = &self.handle;
        let mut next = model.next;
        let reconcile_started = std::time::Instant::now();
        let mut orphans = Vec::new();
        for shard in std::fs::read_dir(root.join("data"))? {
            let shard = shard?;
            let name = shard.file_name();
            let name = name.to_string_lossy();
            let number = u8::from_str_radix(&name, 16).map_err(|_| invalid("data shard name"))?;
            if name != format!("{number:02x}") || !shard.file_type()?.is_dir() {
                return Err(invalid("data shard directory"));
            }
            for entry in std::fs::read_dir(shard.path())? {
                let path = entry?.path();
                if path.extension().and_then(|s| s.to_str()) != Some("data") {
                    continue;
                }
                let id = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| invalid("segment filename"))?;
                if path != data_path(root, id) {
                    return Err(invalid("segment shard mismatch"));
                }
                next = next.max(
                    id.checked_add(1)
                        .ok_or_else(|| invalid("segment id overflow"))?,
                );
                if !model.segments.get(&id).is_some_and(|s| s.durable_end > 0) {
                    orphans.push(path);
                }
            }
        }
        let abandoned: Vec<_> = model
            .segments
            .iter()
            .filter_map(|(&id, s)| (s.durable_end == 0).then_some(id))
            .collect();
        let mut allocations = BTreeMap::new();
        // Resolve old unsealed state before deleting its payloads or accepting
        // new inserts. The allocator high-water mark survives orphan cleanup.
        futures::executor::block_on(tokio::task::unconstrained(async {
            for (&segment, meta) in model
                .segments
                .iter()
                .filter(|(_, s)| !s.sealed && s.durable_end > 0)
            {
                use std::os::unix::fs::MetadataExt;
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .open(self.data_path(segment))?;
                file.set_len(meta.durable_end)?;
                file.sync_all()?;
                #[cfg(test)]
                super::tests::crash("recover_truncate");
                // Restart stops the old append stream. Seal its retained prefix
                // only after trimming the uncommitted tail durably.
                handle
                    .append(Event::Recover { segment }, Ack::Durable)
                    .await?;
                #[cfg(test)]
                super::tests::crash("recover_commit");
                allocations.insert(segment, file.metadata()?.blocks() * 512);
            }
            for old in abandoned {
                handle
                    .append(Event::Replace { old, new: None }, Ack::Durable)
                    .await?;
            }
            handle
                .append(Event::SetNext { next: next.max(1) }, Ack::Durable)
                .await?;
            Ok::<_, io::Error>(())
        }))?;
        for path in orphans {
            std::fs::remove_file(path)?;
        }
        self.next.store(next.max(1), Ordering::Relaxed);
        tracing::info!(root = %root.display(),
            reconcile_ms = reconcile_started.elapsed().as_secs_f64() * 1000.0,
            "small journal recovery reconciled");
        Ok(allocations)
    }
    #[cfg(test)]
    pub fn set_budget(&self, budget: Arc<dyn talon_journal::Maintenance>) {
        self.handle.set_maintenance(budget);
    }
    pub fn allocate(&self) -> io::Result<u64> {
        self.next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| invalid("segment id overflow"))
    }
    pub fn data_path(&self, id: u64) -> PathBuf {
        data_path(&self.root, id)
    }
    pub fn allocated(&self) -> u64 {
        self.handle.allocated_bytes()
    }
    pub async fn append(&self, event: Event, durable: bool) -> io::Result<()> {
        #[cfg(test)]
        if self.control.fail.load(Ordering::Relaxed) {
            self.handle.poison();
            return Err(io::Error::other("injected metadata write failure"));
        }
        self.handle
            .append(event, if durable { Ack::Durable } else { Ack::Written })
            .await
            .map(|_| ())
    }
    pub async fn checkpoint(&self) -> io::Result<()> {
        self.handle
            .append(
                Event::SetNext {
                    next: self.next.load(Ordering::Relaxed),
                },
                Ack::Written,
            )
            .await?;
        self.handle.checkpoint().await
    }

    pub(super) fn start_checkpoints(&self) {
        self.handle.start_checkpoints();
    }

    pub(super) fn stop_checkpoints(&self) {
        self.handle.stop_checkpoints();
    }

    pub(super) fn mark_access_durable(&self, segment: u64, end: u64) {
        self.catalog.mark_access_durable(segment, end);
    }
}
#[cfg(test)]
impl Journal {
    pub(super) fn record_access_recovery(&self, state: DiskState) {
        self.access.replace_test_state(state);
    }

    pub(super) fn access_generation_idle(&self) -> bool {
        self.access_generation.try_write().is_ok()
    }

    pub(super) fn access_writer_idle(&self) -> bool {
        self.access.log_writer_idle()
    }

    pub(super) fn access_state(&self) -> DiskState {
        self.access.state()
    }

    pub(super) fn force_access_snapshot(&self) {
        self.access.checkpoint_interrupted();
    }

    pub(super) fn has_access_base(&self) -> bool {
        self.access.has_base()
    }

    pub(super) fn access_allocated_bytes(&self) -> u64 {
        self.access.allocated_bytes()
    }

    pub(super) fn fail_next_access_allocation_sample(&self) {
        self.access.fail_next_allocation_sample();
    }

    pub(super) fn access_allocation_sample_pending(&self) -> bool {
        self.access.allocation_sample_pending()
    }

    pub(super) async fn with_access_log_writer_held(
        &self,
        work: impl std::future::Future<Output = ()>,
    ) {
        self.access.with_log_writer_held(work).await;
    }
}

fn data_path(root: &Path, id: u64) -> PathBuf {
    root.join("data")
        .join(format!("{:02x}", id % 256))
        .join(format!("{id:020}.data"))
}
fn reject_legacy(root: &Path) -> io::Result<()> {
    if !root.exists() {
        return Ok(());
    }
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let path = entry.path();
        if name == "MANIFEST"
            || name == "MANIFEST.tmp"
            || name == "CURRENT"
            || name.starts_with("ring-")
            || matches!(
                path.extension().and_then(|s| s.to_str()),
                Some("data" | "index")
            )
        {
            return Err(invalid(
                "unsupported legacy small-store format; use an empty cache directory",
            ));
        }
    }
    Ok(())
}
