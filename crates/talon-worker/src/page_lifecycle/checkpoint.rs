use super::*;

/// A round's inventory lets compaction find clean members. It only holds
/// physical slots, which can be reused between inventory and sampling.
pub(crate) struct CheckpointInventory(Box<[Vec<u32>; SHARDS]>);

pub(super) const CHECKPOINT_BATCH: usize = 64;

impl CheckpointInventory {
    pub fn gather(life: &PageLifecycle, first_shard: usize, remaining: usize) -> Self {
        let mut groups = Box::new(std::array::from_fn(|_| Vec::new()));
        let ceiling = life.index.policy_scan_ceiling();
        let mut cursor = 0;
        while cursor < ceiling {
            let (next, _visited) =
                life.index
                    .visit_paged_slots(cursor, ceiling, CHECKPOINT_BATCH, |slot, id| {
                        let shard = disk_shard_key(id);
                        if (shard + SHARDS - first_shard) % SHARDS < remaining {
                            groups[shard]
                                .push(u32::try_from(slot).expect("directory slot fits in u32"));
                        }
                    });
            cursor = next;
            #[cfg(test)]
            life.count_inventory_batch(_visited);
        }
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
        retry.index.with_page_slot(retry.slot, |id, rows| {
            if rows.address(id) == self.address {
                retry
                    .index
                    .page_work()
                    .mark(id, retry.slot, retry.oldest, true);
            }
        });
    }
}

impl PageLifecycle {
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
            let work = self.checkpoint_state(shard, lock)?;
            Ok((
                ceiling,
                work.membership,
                work.membership != work.checkpointed_membership || !work.dirty.is_empty(),
            ))
        })?
    }

    fn checkpoint_state(
        &self,
        shard: usize,
        lock: CheckpointLock,
    ) -> Result<std::sync::MutexGuard<'_, CheckpointShard>, CheckpointContended> {
        let state = self.index.page_work().shard(shard);
        lock.lock(|| state.lock(), || state.try_lock())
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

    /// Delta checkpoints jump directly between dirty group bits.
    pub fn checkpoint_dirty_slots(
        &self,
        shard: usize,
        cursor: &mut usize,
        ceiling: usize,
        lock: CheckpointLock,
    ) -> Result<Vec<usize>, CheckpointContended> {
        let work = self.checkpoint_state(shard, lock)?;
        let mut slots = Vec::new();
        while slots.len() < 64 {
            let Some(slot) = work.next_dirty(*cursor, ceiling) else {
                *cursor = ceiling;
                break;
            };
            slots.push(slot);
            *cursor = slot + 1;
        }
        Ok(slots)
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
                let mut work = self.checkpoint_state(shard, lock)?;
                let dirty = work.get(slot);
                if !full && dirty.is_none() {
                    return Ok(None);
                }
                // A later tombstone must still be followed by the replacement
                // of any reincarnated block. The final shutdown pass also reads
                // without clearing so contention or an oversized delta can skip
                // the shard without needing any lock to roll back.
                let revision = work.membership;
                let consume = matches!(lock, CheckpointLock::Wait) && revision == membership;
                let touched = if consume { work.take(slot) } else { None };
                drop(work);
                let replace = full || dirty.is_some_and(|(_, replace)| replace);
                let incarnation = PageIncarnation::of(&rows);
                let next_page = batch.read(&rows, 0, replace, consume);
                let sample = PageSnapshot {
                    address: rows.address(key),
                    resident: rows.len() != 0,
                    replace,
                    records: Vec::new(),
                    rollback: touched.map(|(oldest, _)| CheckpointRetry {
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
                    let work = self.checkpoint_state(shard, lock)?;
                    anyhow::ensure!(
                        work.membership == revision,
                        "catalog access incarnation changed"
                    );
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

    pub fn checkpoint_journal(
        &self,
        shard: usize,
        membership: u64,
        lock: CheckpointLock,
    ) -> Result<(JournalState, Vec<Address>), CheckpointContended> {
        let work = self.checkpoint_state(shard, lock)?;
        let mut journal = work.journal;
        journal.full |= work.removal_overflow != 0;
        let removed = if journal.compact() {
            Vec::new()
        } else {
            work.removed
                .range(..=membership)
                .map(|(_, address)| *address)
                .collect()
        };
        Ok((journal, removed))
    }

    pub fn set_checkpoint_journal(&self, shard: usize, journal: JournalState) {
        self.index.page_work().shard(shard).lock().unwrap().journal = journal;
    }

    pub fn require_checkpoint_rebuild(&self, shard: usize) {
        self.index
            .page_work()
            .shard(shard)
            .lock()
            .unwrap()
            .journal
            .full = true;
    }

    pub fn checkpoint_finished(&self, shard: usize, membership: u64) {
        let mut work = self.index.page_work().shard(shard).lock().unwrap();
        work.checkpointed_membership = membership;
        // Taking the last dirty group can leave an empty B-tree root. Release
        // its allocation once the checkpoint owns no dirty work to retry.
        if work.dirty.is_empty() {
            work.dirty.clear();
        }
        work.removed.retain(|&revision, _| revision > membership);
        if work.removal_overflow <= membership {
            work.removal_overflow = 0;
        }
    }

    pub fn checkpoint_recovered(&self, shard: usize) {
        self.index
            .page_work()
            .shard(shard)
            .lock()
            .unwrap()
            .membership += 1;
    }

    pub fn checkpoint_backlog(&self) -> (usize, usize) {
        let mut removals = 0;
        let mut rebuilds = 0;
        if let Some(shards) = self.index.page_work().shards.get() {
            for shard in shards.iter() {
                let work = shard.lock().unwrap();
                removals += work.removed.len();
                let pending =
                    work.membership != work.checkpointed_membership || !work.dirty.is_empty();
                rebuilds +=
                    usize::from(pending && (work.journal.compact() || work.removal_overflow != 0));
            }
        }
        (removals, rebuilds)
    }

    pub fn dirty_summary(&self) -> (usize, Option<u64>) {
        let mut count = 0;
        let mut oldest: Option<u64> = None;
        for shard in self
            .index
            .page_work()
            .shards
            .get()
            .into_iter()
            .flat_map(|shards| shards.iter())
        {
            for dirty in shard.lock().unwrap().dirty.values() {
                count += dirty.slots.count_ones() as usize;
                oldest = Some(oldest.map_or(dirty.oldest, |old| old.min(dirty.oldest)));
            }
        }
        (count, oldest)
    }
}
