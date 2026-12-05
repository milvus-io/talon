use super::*;

impl MutationGates {
    async fn gate(self: &Arc<Self>, id: &BlockKey, stripe: usize) -> Arc<PageMutationGate> {
        let mut active = self.blocks.lock().await;
        if let Some(gate) = active.get(id).and_then(Weak::upgrade) {
            return gate;
        }
        let gate = Arc::new(PageMutationGate {
            owner: Arc::downgrade(self),
            id: id.clone(),
            directory: self.directories[stripe].clone(),
            block: Arc::default(),
        });
        active.insert(id.clone(), Arc::downgrade(&gate));
        gate
    }

    fn remove_idle(active: &mut HashMap<BlockKey, Weak<PageMutationGate>>, id: &BlockKey) {
        // A new operation may have replaced the expired weak entry while
        // cleanup waited. A live gate must remain registered.
        if active.get(id).is_some_and(|gate| gate.strong_count() == 0) {
            active.remove(id);
        }
    }
}

impl Drop for PageMutationGate {
    fn drop(&mut self) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        if let Ok(mut active) = owner.blocks.try_lock() {
            MutationGates::remove_idle(&mut active, &self.id);
            return;
        }
        // Cancellation and completion can both drop the last gate while a
        // timed GC attempt still owns I/O permits. Never wait in that drop.
        let id = self.id.clone();
        let cleanup = async move {
            MutationGates::remove_idle(&mut *owner.blocks.lock().await, &id);
        };
        if talon_uring::on_ring() {
            drop(talon_uring::spawn_local(cleanup));
        } else {
            tokio::spawn(cleanup);
        }
    }
}

/// A lookup key and the mutation gate pool. Creating this value does not
/// publish an index row. Only async mutations allocate a gate.
#[derive(Clone)]
pub(crate) struct PagedMutation {
    pub id: BlockKey,
    pub(super) index: Arc<crate::BlockIndex>,
    pub(super) gates: Arc<MutationGates>,
}

impl PagedMutation {
    async fn gate(&self) -> Arc<PageMutationGate> {
        let mut hash = DefaultHasher::new();
        self.id.hash(&mut hash);
        self.gates
            .gate(&self.id, hash.finish() as usize % DIRECTORY_SHARDS)
            .await
    }

    pub async fn lock(&self) -> PageMutationGuard {
        let gate = self.gate().await;
        let directory = gate.directory.clone().read_owned().await;
        let block = futures::future::Either::Right(gate.block.clone().write_owned().await);
        PageMutationGuard {
            _block: block,
            _directory: directory,
            _gate: gate,
        }
    }

    pub async fn lock_page_fill(&self) -> PageMutationGuard {
        let gate = self.gate().await;
        let directory = gate.directory.clone().read_owned().await;
        let block = futures::future::Either::Left(gate.block.clone().read_owned().await);
        PageMutationGuard {
            _block: block,
            _directory: directory,
            _gate: gate,
        }
    }

    pub fn has_pages(&self) -> bool {
        self.index
            .with_pages(&self.id, false, |_, rows| {
                rows.iter_from(0).next().is_some()
            })
            .unwrap_or(false)
    }

    pub fn cleanup_finished(&self) {
        self.index.with_pages(&self.id, true, |slot, _| {
            self.index.page_work().clear_pending(slot)
        });
    }

    #[cfg(test)]
    pub fn page_keys(&self) -> Vec<u32> {
        self.index
            .with_pages(&self.id, false, |_, rows| {
                rows.iter_from(0).map(|(page, _)| page).collect()
            })
            .unwrap_or_default()
    }

    pub fn restore_ages(&self, records: &BTreeMap<u32, u64>) -> (u64, u64) {
        self.index
            .with_pages(&self.id, true, |_, rows| {
                let mut resident = 0;
                let mut missing = 0;
                for (page, row) in rows.iter_from(0) {
                    let access = records.get(&page).copied();
                    row.restore(access);
                    resident += 1;
                    missing += u64::from(access.is_none());
                }
                (resident, missing)
            })
            .unwrap_or_default()
    }

    /// A fill preserves any newer read age recorded after the durable row
    /// became visible. Startup restores the age before serving reads.
    pub fn register(&self, page: PageIndex, access: Option<u64>, now: u64, fill: bool) {
        self.index.with_pages(&self.id, true, |slot, rows| {
            let Some(row) = rows.get(page.0) else { return };
            if fill {
                self.index
                    .page_work()
                    .record_fill(&self.id, slot, page, row, access, now);
            } else {
                row.restore(access);
            }
        });
    }

    /// Under the fill gate, register the published page and pin it for both
    /// lifecycle and capacity eviction with a single directory lookup.
    pub(crate) fn pin_catalog_fill(
        &self,
        page: PageIndex,
        now: Option<u64>,
    ) -> (Option<PageReadGuard>, Option<crate::eviction::LruPin>) {
        self.index
            .with_pages(&self.id, false, |slot, rows| {
                let row = rows.get(page.0)?;
                self.index.page_work().record_fill(
                    &self.id,
                    slot,
                    page,
                    row,
                    now,
                    now.unwrap_or_default(),
                );
                let read = PageReadGuard::acquire(
                    &self.index,
                    slot,
                    page.0,
                    std::iter::once((row.state, ())),
                    |_, ()| {},
                );
                let pin = row.state.admitted().then(|| {
                    crate::eviction::LruPin::compact(self.index.pin_catalog_page(slot, page))
                });
                Some((read, pin))
            })
            .flatten()
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub fn register_fixture(&self, page: PageIndex, access: Option<u64>, now: u64, fill: bool) {
        let id = self.id.materialize();
        self.index
            .init_paged(id.clone(), 1, u64::from(id.block_size));
        self.index.mark_page_allocated(&id, page, 0);
        self.register(page, access, now, fill);
    }

    pub fn acquire(&self, page: PageIndex) -> Option<PageReadGuard> {
        self.index.with_pages(&self.id, false, |slot, rows| {
            let row = rows.get(page.0)?;
            PageReadGuard::acquire(
                &self.index,
                slot,
                page.0,
                std::iter::once((row.state, ())),
                |_, ()| {},
            )
        })?
    }

    pub fn candidate(&self, page: PageIndex) -> Option<GcCandidate> {
        self.index.with_pages(&self.id, false, |slot, rows| {
            let row = rows.get(page.0)?;
            let flags = row.state.load(Ordering::Acquire);
            self.select(slot, page.0, row.state, 0, flags)
        })?
    }

    pub(super) fn select(
        &self,
        slot: usize,
        page: u32,
        state: &PageWord,
        reason: usize,
        flags: u32,
    ) -> Option<GcCandidate> {
        let lease = self
            .index
            .page_work()
            .select_page(slot, page, state, flags)?;
        Some(GcCandidate {
            block: self.clone(),
            page: PageIndex(page),
            lease: Arc::new(lease),
            reason,
        })
    }

    pub fn claim(&self, c: &GcCandidate, now: u64, tti: Option<u64>) -> bool {
        let work = self.index.page_work();
        if !c.lease.belongs_to(work) {
            return false;
        }
        self.index
            .with_pages(&self.id, false, |slot, rows| {
                let Some(row) = rows.get(c.page.0) else {
                    return false;
                };
                work.claim_page(slot, row, &c.lease, now, tti)
            })
            .unwrap_or(false)
    }

    pub fn abort(&self, c: &GcCandidate, reason: usize) {
        let work = self.index.page_work();
        if !c.lease.belongs_to(work) {
            return;
        }
        self.index.with_pages(&self.id, true, |slot, rows| {
            let Some(row) = rows.get(c.page.0) else {
                return;
            };
            work.abort_page(slot, row, &c.lease, reason);
        });
    }

    pub fn claim_all_pages(&self) -> Option<BlockPageClaim> {
        let mut claim = BlockPageClaim::new(self.index.page_work().clone());
        // The exclusive directory (standalone: page table) borrow serializes
        // this check with complete range pin and release, while the stripe
        // separates pending GC selections from reads and claimed deletions.
        let valid = self.index.with_pages(&self.id, true, |slot, rows| {
            claim.acquire(slot, rows.len(), false).is_some()
        });
        valid.unwrap_or(true).then_some(claim)
    }

    pub(crate) fn try_claim_catalog_ownership(
        &self,
        candidate: &crate::eviction::StaleBlockCandidate,
    ) -> Option<(BlockPageClaim, u64)> {
        let mut claim = BlockPageClaim::new(self.index.page_work().clone());
        let bytes = self
            .index
            .try_claim_catalog_ownership(candidate, |slot, len| claim.acquire(slot, len, true))?;
        Some((claim, bytes))
    }

    #[cfg(test)]
    pub fn last_access(&self, page: u32) -> Option<u64> {
        self.index
            .with_pages(&self.id, false, |_, rows| rows.get(page)?.age())?
    }

    #[cfg(test)]
    pub fn dirty(&self) -> Option<(u64, bool)> {
        self.index.with_pages(&self.id, false, |slot, _| {
            self.index
                .page_work()
                .shard(disk_shard_key(&self.id))
                .lock()
                .unwrap()
                .get(slot)
        })?
    }

    #[cfg(test)]
    pub fn hold_rows(&self) -> PageTable {
        self.index.legacy_pages(&self.id).unwrap()
    }
}

impl BlockPageClaim {
    fn new(work: Arc<PageWork>) -> Self {
        Self {
            work,
            operation: None,
            len: 0,
        }
    }

    fn acquire(&mut self, slot: usize, len: usize, nonblocking: bool) -> Option<()> {
        let operations = self.work.operations(slot);
        let mut active = if nonblocking {
            crate::lock::uncontended(operations.try_lock())?
        } else {
            operations.lock().unwrap()
        };
        if active.blocks_claim(slot) {
            return None;
        }
        let identity = self.work.next_identity();
        active.insert((slot, BLOCK_CLAIM), identity);
        self.operation = Some((slot, identity));
        self.len = len;
        Some(())
    }

    pub fn len(&self) -> usize {
        self.len
    }
}
impl Drop for BlockPageClaim {
    fn drop(&mut self) {
        if let Some((slot, identity)) = self.operation {
            let mut active = self.work.operations(slot).lock().unwrap();
            #[cfg(test)]
            {
                let barrier = self.work.block_claim_drop_barrier.lock().unwrap().take();
                if let Some((dropping, resume)) = barrier {
                    let _ = dropping.send(());
                    let _ = resume.recv();
                }
            }
            if active.get((slot, BLOCK_CLAIM)) == Some(identity) {
                active.remove((slot, BLOCK_CLAIM));
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct GcCandidate {
    pub block: PagedMutation,
    pub page: PageIndex,
    lease: Arc<PageSelection>,
    pub reason: usize,
}
