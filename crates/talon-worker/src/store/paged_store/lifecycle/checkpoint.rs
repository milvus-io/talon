use super::*;
use crate::fs::page_access_shard::{self, JournalState};
use std::path::Path;

/// Prepared shard access checkpoint ready for durable frame sync and commit.
pub(crate) struct PreparedShardCheckpoint {
    pub membership: u64,
    pub snapshots: Vec<PageSnapshot>,
    pub journal: JournalState,
    pub full: bool,
    pub bytes: Vec<u8>,
}

/// A round's inventory lets compaction find clean members. It only holds
/// physical slots, which can be reused between inventory and sampling.
pub(crate) struct CheckpointInventory(Box<[Vec<u32>; SHARDS]>);

pub(super) const CHECKPOINT_BATCH: usize = 64;

impl CheckpointInventory {
    pub fn gather(life: &PageLifecycle, first_shard: usize, remaining: usize) -> Self {
        let mut groups = Box::new(std::array::from_fn(|_| Vec::new()));
        life.visit_checkpoint_slots(|slot, id| {
            let shard = disk_shard_key(id);
            if (shard + SHARDS - first_shard) % SHARDS < remaining {
                groups[shard].push(u32::try_from(slot).expect("directory slot fits in u32"));
            }
        });
        Self(groups)
    }

    pub fn take_shard(&mut self, shard: usize) -> Vec<u32> {
        std::mem::take(&mut self.0[shard])
    }
}

struct CheckpointBatch {
    records: [(u32, u64); CHECKPOINT_BATCH],
    len: usize,
}

impl Default for CheckpointBatch {
    fn default() -> Self {
        Self {
            records: [(0, 0); CHECKPOINT_BATCH],
            len: 0,
        }
    }
}

impl CheckpointBatch {
    fn read(
        &mut self,
        rows: &PageSet<'_>,
        start: u32,
        replace: bool,
        consume: bool,
    ) -> Option<u32> {
        self.len = 0;
        let mut pages = rows.iter_from(start);
        for (page, row) in pages.by_ref().take(CHECKPOINT_BATCH) {
            let state = if consume {
                row.state.fetch_and(!DIRTY, Ordering::Relaxed)
            } else {
                row.state.load(Ordering::Relaxed)
            };
            if replace || state & DIRTY != 0 {
                if let Some(age) = row.age() {
                    self.records[self.len] = (page, age);
                    self.len += 1;
                }
            }
        }
        pages.next().map(|(page, _)| page)
    }
}

pub(crate) struct PageSnapshot {
    pub address: Address,
    pub records: Vec<(u32, u64)>,
    pub resident: bool,
    pub replace: bool,
    rollback: Option<CheckpointRetry>,
}
impl PageSnapshot {
    /// An earlier slot and a later reused slot may both have sampled the
    /// same logical block. Keep the last sample, including empty replacements.
    pub fn keep_latest(samples: &mut Vec<Self>) {
        let mut seen = HashSet::new();
        samples.reverse();
        samples.retain(|sample| seen.insert(sample.address));
        samples.reverse();
    }

    pub fn commit(mut self) {
        self.rollback = None;
    }
}

struct CheckpointRetry {
    index: Arc<crate::BlockIndex>,
    slot: usize,
    oldest: u64,
}

impl Drop for PageSnapshot {
    fn drop(&mut self) {
        let Some(retry) = self.rollback.take() else {
            return;
        };
        // A removed identity has its own tombstone. Retry a live identity's
        // entire block, using its current ages even if it was recreated.
        retry
            .index
            .retry_page_checkpoint(retry.slot, &self.address, retry.oldest);
    }
}

impl PageLifecycle {
    pub(crate) fn checkpoint_work(&self) -> crate::index::access::pages::PageCheckpoints<'_> {
        self.index.page_checkpoints()
    }

    fn visit_checkpoint_slots(&self, mut visit: impl FnMut(usize, &BlockKey)) {
        let ceiling = self.index.policy_scan_ceiling();
        let mut cursor = 0;
        while cursor < ceiling {
            let (next, _visited) =
                self.index
                    .visit_paged_slots(cursor, ceiling, CHECKPOINT_BATCH, &mut visit);
            cursor = next;
            #[cfg(test)]
            self.count_inventory_batch(_visited);
        }
    }

    pub fn checkpoint_gate(&self, shard: usize) -> Arc<tokio::sync::Mutex<()>> {
        self.checkpoints[shard].clone()
    }

    #[cfg(test)]
    fn count_inventory_batch(&self, visits: usize) {
        self.checkpoint_inventory_work[0].fetch_add(visits, Ordering::Relaxed);
        self.checkpoint_inventory_work[1].fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub fn checkpoint_inventory_work(&self) -> (usize, usize) {
        let [visits, locks] = &self.checkpoint_inventory_work;
        (
            visits.load(Ordering::Relaxed),
            locks.load(Ordering::Relaxed),
        )
    }

    #[cfg(test)]
    pub fn checkpoint_start(&self, shard: usize) -> (usize, u64, bool) {
        self.checkpoint_start_with(shard, CheckpointLock::Wait)
            .unwrap()
    }

    pub fn checkpoint_start_with(
        &self,
        shard: usize,
        lock: CheckpointLock,
    ) -> Result<(usize, u64, bool), CheckpointContended> {
        self.index.checkpoint_slot_ceiling(lock, |ceiling| {
            let (membership, pending) = self.checkpoint_work().checkpoint_status(shard, lock)?;
            Ok((ceiling, membership, pending))
        })?
    }

    /// Startup groups compact slab indices once, so restoring many shards does
    /// not rescan the directory 256 times or retain a second set of block keys.
    pub fn recovery_slots(&self) -> [Vec<usize>; SHARDS] {
        let mut shards = std::array::from_fn(|_| Vec::new());
        self.index.visit_paged_slots(
            0,
            self.index.policy_scan_ceiling(),
            usize::MAX,
            |slot, id| shards[disk_shard_key(id)].push(slot),
        );
        shards
    }

    #[cfg(test)]
    pub fn recovery_block(&self, slot: usize) -> Option<PagedMutation> {
        self.recovery_entry(slot).map(|(_, block)| block)
    }

    pub fn recovery_entry(&self, slot: usize) -> Option<(Address, PagedMutation)> {
        self.index.with_page_slot(slot, |key, rows| {
            (rows.address(key), self.mutation(key.clone()))
        })
    }

    /// Apply validated ages to a newly attached catalog row. Its other ages
    /// are still unknown.
    pub fn restore_catalog_ages(&self, slot: usize, records: &BTreeMap<u32, u64>) -> u64 {
        self.index
            .with_page_slot(slot, |_, rows| {
                let mut known = 0;
                for (&page, &age) in records {
                    if let Some(row) = rows.get(page) {
                        row.restore(Some(age));
                        known += 1;
                    }
                }
                known
            })
            .unwrap_or_default()
    }

    pub fn checkpoint_snapshot(
        &self,
        shard: usize,
        slot: usize,
        full: bool,
        membership: u64,
        lock: CheckpointLock,
        remaining_bytes: &mut usize,
    ) -> anyhow::Result<Option<PageSnapshot>> {
        self.sample_checkpoint(
            (shard, membership),
            slot,
            full,
            lock,
            remaining_bytes,
            || {},
        )
    }

    pub(super) fn sample_checkpoint(
        &self,
        (shard, membership): (usize, u64),
        slot: usize,
        full: bool,
        lock: CheckpointLock,
        remaining_bytes: &mut usize,
        mut between_batches: impl FnMut(),
    ) -> anyhow::Result<Option<PageSnapshot>> {
        let mut batch = CheckpointBatch::default();
        let Some((mut sample, key, incarnation, revision, consume, mut next_page)) = self
            .index
            .checkpoint_pages(slot, lock, |key, rows| -> Result<_, CheckpointContended> {
                if disk_shard_key(key) != shard {
                    return Ok(None);
                }
                let Some(crate::index::access::pages::CheckpointSample {
                    revision,
                    consume,
                    oldest,
                    replace,
                }) = self
                    .checkpoint_work()
                    .begin_checkpoint_sample(shard, slot, full, membership, lock)?
                else {
                    return Ok(None);
                };
                let incarnation = PageIncarnation::of(&rows);
                let next_page = batch.read(&rows, 0, replace, consume);
                let sample = PageSnapshot {
                    address: rows.address(key),
                    resident: rows.len() != 0,
                    replace,
                    records: Vec::new(),
                    rollback: oldest.map(|oldest| CheckpointRetry {
                        index: self.index.clone(),
                        slot,
                        oldest,
                    }),
                };
                Ok(Some((
                    sample,
                    key.clone(),
                    incarnation,
                    revision,
                    consume,
                    next_page,
                )))
            })?
            .transpose()?
            .flatten()
        else {
            return Ok(None);
        };
        let mut available = remaining_bytes
            .checked_sub(RECORD_HEADER)
            .ok_or(CheckpointTooLarge)?;
        loop {
            available = available
                .checked_sub(batch.len * PAGE_BYTES)
                .ok_or(CheckpointTooLarge)?;
            sample
                .records
                .extend_from_slice(&batch.records[..batch.len]);
            let Some(page) = next_page else { break };
            between_batches();
            let next = self.index.checkpoint_pages(slot, lock, |id, rows| {
                if id != &key || !incarnation.matches(&rows) {
                    return Ok(None);
                }
                // For catalog rows without a DiskId, a same-key reuse cannot
                // be distinguished from other removals. Retry the whole cut.
                if matches!(incarnation, PageIncarnation::Catalog(None)) {
                    let (membership, _) = self.checkpoint_work().checkpoint_status(shard, lock)?;
                    anyhow::ensure!(membership == revision, "catalog access incarnation changed");
                }
                Ok::<_, anyhow::Error>(Some(batch.read(&rows, page, sample.replace, consume)))
            })?;
            let Some(Some(next)) = next.transpose()? else {
                return Ok(None);
            };
            next_page = next;
        }
        *remaining_bytes = available;
        Ok(Some(sample))
    }

    /// Prepare one shard's advisory page-access checkpoint using the shared
    /// production sampling and frame encoding sequence.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_shard_checkpoint(
        &self,
        paged_root: &Path,
        page_size: u32,
        shard: usize,
        remaining: usize,
        inventory: &mut Option<CheckpointInventory>,
        lock: CheckpointLock,
        body_limit: usize,
        force_full: bool,
    ) -> anyhow::Result<Option<PreparedShardCheckpoint>> {
        let (mut ceiling, mut membership, dirty) = self.checkpoint_start_with(shard, lock)?;
        let (journal, removed) = self
            .checkpoint_work()
            .checkpoint_journal(shard, membership, lock)?;
        if matches!(lock, CheckpointLock::Try) && !force_full && journal.compact() {
            return Ok(None);
        }
        let full = force_full || (dirty && journal.compact());
        if full && inventory.is_none() {
            *inventory = Some(CheckpointInventory::gather(self, shard, remaining));
        }
        // Retire this shard's slots on its turn, including clean and delta ticks.
        let slots = inventory
            .as_mut()
            .map(|inventory| inventory.take_shard(shard));
        if !dirty && !force_full {
            return Ok(None);
        }
        let slots = if full {
            slots.unwrap_or_default()
        } else {
            Vec::new()
        };
        if full {
            // The inventory can predate this gate by many ticks. Capture
            // the shard cut after gathering it, under directory -> shard order.
            (ceiling, membership, _) = self.checkpoint_start_with(shard, lock)?;
        }
        let mut snapshots = Vec::new();
        let mut remaining_bytes = body_limit
            .checked_sub(removed.len() * RECORD_HEADER)
            .ok_or(CheckpointTooLarge)?;
        let mut sample_slot = |slot| -> anyhow::Result<()> {
            if let Some(snapshot) =
                self.checkpoint_snapshot(shard, slot, full, membership, lock, &mut remaining_bytes)?
            {
                snapshots.push(snapshot);
            }
            Ok(())
        };
        for &slot in &slots {
            sample_slot(slot as usize)?;
        }
        // New paged members publish existing dirty bits. A bit persists until
        // a sample consumes it or removal records a tombstone. Any pre-cut
        // member the inventory missed is therefore found by this same walk
        // used for deltas. Inventory slots have already had their sample.
        let mut cursor = 0;
        while cursor < ceiling {
            for slot in
                self.checkpoint_work()
                    .checkpoint_dirty_slots(shard, &mut cursor, ceiling, lock)?
            {
                if slots.binary_search(&(slot as u32)).is_err() {
                    sample_slot(slot)?;
                }
            }
        }
        if full {
            PageSnapshot::keep_latest(&mut snapshots);
        }
        let dir = paged_root.join(format!("{shard:02x}"));
        if !dir.try_exists()? && snapshots.iter().all(|sample| !sample.resident) {
            if matches!(lock, CheckpointLock::Wait) {
                for sample in snapshots {
                    sample.commit();
                }
                self.checkpoint_work()
                    .checkpoint_finished(shard, membership);
            }
            return Ok(None);
        }
        let bytes = page_access_shard::prepare(
            &dir,
            page_size,
            journal,
            full,
            removed
                .into_iter()
                .map(|address| (address, &[][..], true))
                .chain(
                    snapshots
                        .iter()
                        .filter(|sample| !full || sample.resident)
                        .map(|sample| (sample.address, sample.records.as_slice(), sample.replace)),
                ),
        )?;
        Ok(Some(PreparedShardCheckpoint {
            membership,
            snapshots,
            journal,
            full,
            bytes,
        }))
    }

    /// Finalize a prepared shard checkpoint strictly after durable frame sync.
    pub(crate) fn finish_shard_checkpoint(
        &self,
        shard: usize,
        membership: u64,
        snapshots: Vec<PageSnapshot>,
        flushed: anyhow::Result<(JournalState, usize)>,
    ) -> anyhow::Result<(usize, usize)> {
        let (journal, bytes) = match flushed {
            Ok(published) => published,
            Err(error) => {
                self.checkpoint_work().require_checkpoint_rebuild(shard);
                return Err(error);
            }
        };
        let count = snapshots.iter().filter(|sample| sample.resident).count();
        self.checkpoint_work()
            .set_checkpoint_journal(shard, journal);
        for sample in snapshots {
            sample.commit();
        }
        self.checkpoint_work()
            .checkpoint_finished(shard, membership);
        Ok((count, bytes))
    }
}
