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
    pub(crate) fn checkpoint_work(&self) -> &crate::index::pages::PageWork {
        self.index.page_work()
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
            let (membership, pending) = self.index.page_work().checkpoint_status(shard, lock)?;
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
                let Some(crate::index::pages::CheckpointSample {
                    revision,
                    consume,
                    oldest,
                    replace,
                }) = self
                    .index
                    .page_work()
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
                    let (membership, _) = self.index.page_work().checkpoint_status(shard, lock)?;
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
}
