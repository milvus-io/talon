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
        self.index.finish_page_cleanup(&self.id);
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

    pub fn register(&self, page: PageIndex, access: Option<u64>, now: u64, fill: bool) {
        self.index
            .register_page_access(&self.id, page, access, now, fill);
    }

    pub(crate) fn pin_catalog_fill(
        &self,
        page: PageIndex,
        now: Option<u64>,
    ) -> (Option<PageReadGuard>, Option<crate::eviction::LruPin>) {
        let (read, pin) = self.index.pin_catalog_fill(&self.id, page, now);
        (read, pin.map(crate::eviction::LruPin::compact))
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
        let lease = self.index.select_page(slot, page, state, flags)?;
        Some(GcCandidate {
            block: self.clone(),
            page: PageIndex(page),
            lease: Arc::new(lease),
            reason,
        })
    }

    pub fn claim(&self, c: &GcCandidate, now: u64, tti: Option<u64>) -> bool {
        self.index.claim_page(&self.id, c.page, &c.lease, now, tti)
    }

    pub fn abort(&self, c: &GcCandidate, reason: usize) {
        self.index.abort_page(&self.id, c.page, &c.lease, reason);
    }

    pub fn claim_all_pages(&self) -> Option<BlockPageClaim> {
        self.index.claim_all_pages(&self.id)
    }

    pub(crate) fn try_claim_catalog_ownership(
        &self,
        candidate: &crate::eviction::StaleBlockCandidate,
    ) -> Option<(BlockPageClaim, u64)> {
        self.index.try_claim_catalog_ownership(candidate)
    }

    #[cfg(any(test, feature = "fuzzing"))]
    pub fn last_access(&self, page: u32) -> Option<u64> {
        self.index
            .with_pages(&self.id, false, |_, rows| rows.get(page)?.age())?
    }

    #[cfg(test)]
    pub fn dirty(&self) -> Option<(u64, bool)> {
        self.index.with_pages(&self.id, false, |slot, _| {
            self.index
                .page_checkpoints()
                .slot_dirty(disk_shard_key(&self.id), slot)
        })?
    }

    #[cfg(test)]
    pub fn hold_rows(&self) -> PageTable {
        self.index.legacy_pages(&self.id).unwrap()
    }
}

#[derive(Clone)]
pub(crate) struct GcCandidate {
    pub block: PagedMutation,
    pub page: PageIndex,
    lease: Arc<PageSelection>,
    pub reason: usize,
}
