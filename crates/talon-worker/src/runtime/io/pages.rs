use super::*;

impl WorkerRuntime {
    /// Checkpoint-enabled runtimes track ages even while TTI collection is off.
    pub(in crate::runtime) fn page_access_time(&self) -> Option<u64> {
        self.page_lifecycle
            .tracks_access()
            .then(|| self.page_clock.now())
    }

    /// Return a page from L1 or the on-disk page file, promoting L2 hits to L1.
    pub(in crate::runtime) async fn cached_page(
        &self,
        block: &BlockId,
        page: PageIndex,
        block_len: u64,
    ) -> anyhow::Result<Option<bytes::Bytes>> {
        let Some((disk_id, access)) =
            self.index
                .page_reads_and_touch_at(block, page, PageIndex(page.0 + 1))
        else {
            return Ok(None);
        };
        if self.l1.is_enabled() {
            if let Some(bytes) = self.l1.get_page(block, page) {
                self.metrics.record_l1_hit();
                talon_telemetry::cache_tier("l1");
                access.record_access_and_release(self.page_access_time());
                tracing::debug!(target: "talon_worker::runtime", block = %block, page = page.0, tier = "l1", "HIT");
                return Ok(Some(bytes));
            }
            self.metrics.record_l1_miss();
        }
        let paged = self.paged.as_ref().expect("paged store");
        let len = talon_core::page_len(block_len, paged.page_size(), page);
        match paged.get_page_bytes_at(block, disk_id, page, len).await {
            Ok(bytes) => {
                self.metrics.record_l2_hit();
                talon_telemetry::cache_tier("l2");
                tracing::debug!(target: "talon_worker::runtime", block = %block, page = page.0, tier = "l2", "HIT");
                if self.l1.is_enabled() {
                    self.admit_l1_page(block, page, bytes.clone());
                }
                // Keep read ownership through L1 admission so GC cannot remove
                // the page just before we publish an otherwise stale L1 entry.
                access.record_access_and_release(self.page_access_time());
                Ok(Some(bytes))
            }
            Err(Error::NotFound(_)) => {
                // Index said present but the file is gone — an eviction race.
                // Drop the stale bit so the miss path re-fetches it.
                // Do not clear metadata after an asynchronous read: a concurrent
                // same-key commit may have repaired the file. Commit/GC owns cleanup.
                self.metrics.record_l2_miss();
                Ok(None)
            }
            Err(error) => Err(anyhow::anyhow!("read cached page: {error}")),
        }
    }

    /// Commit one fetched page and update its L1/L2 residency bookkeeping.
    pub(in crate::runtime) async fn commit_fetched_page(
        &self,
        block: &BlockId,
        page: PageIndex,
        block_len: u64,
        bytes: impl Into<talon_uring::Payload>,
    ) -> anyhow::Result<()> {
        self.commit_fetched_page_inner(block, page, block_len, bytes.into(), false)
            .await
    }

    pub(super) async fn commit_fetched_page_inner(
        &self,
        block: &BlockId,
        page: PageIndex,
        block_len: u64,
        bytes: talon_uring::Payload,
        warm_only: bool,
    ) -> anyhow::Result<()> {
        let runtime = self.clone();
        let id = block.clone();
        let operation = talon_telemetry::Operation::new(
            "talon.cache.page_commit",
            "internal",
            talon_telemetry::TraceParent::Inherit,
        );
        self.page_mutations
            .run(async move {
                let result = operation
                    .scope(async move {
                        let state = runtime.page_lifecycle.block(&id);
                        let _gate = if warm_only {
                            state.lock_page_fill().await
                        } else {
                            state.lock().await
                        };
                        if runtime
                            .small
                            .as_ref()
                            .is_some_and(|small| small.contains(&id))
                        {
                            anyhow::bail!(
                                "page admission conflicts with small store residency for {id}"
                            );
                        }
                        if matches!(
                            runtime.index.summary(&id).map(|m| m.shape),
                            Some(BlockShape::Whole)
                        ) {
                            return Ok::<_, anyhow::Error>(());
                        }
                        let paged = runtime.paged.as_ref().expect("paged store").clone();
                        let publishes = paged.publishes_to(&runtime.index);
                        anyhow::ensure!(
                            publishes || !paged.journaled() || !runtime.index.uses_catalog(),
                            "paged store and runtime have different catalogs"
                        );
                        // A standalone attachment owns only the pages it publishes.
                        // Keep existing journal-owned geometry intact.
                        if !paged.journaled() && runtime.index.has_journaled_pages(&id) {
                            return Ok(());
                        }
                        let value = bytes.clone();
                        let checksum = id
                            .offset
                            .checked_add(u64::from(page.0) * u64::from(paged.page_size()))
                            .and_then(|offset| value.page_checksum(offset));
                        let (allocated, disk_id) = paged
                            .commit_page_payload(&id, page, block_len, value, checksum)
                            .await?;
                        if !publishes {
                            runtime.index.publish_page(
                                &id,
                                page,
                                paged.page_size(),
                                block_len,
                                allocated,
                                disk_id,
                            );
                        }
                        let now = runtime.page_access_time();
                        let (_read, _pin) = if runtime.index.uses_catalog() {
                            state.pin_catalog_fill(page, now)
                        } else {
                            state.register(page, now, now.unwrap_or_default(), true);
                            (
                                state.acquire(page),
                                runtime.lru.pin_guard(CacheUnit::Page(id.clone(), page)),
                            )
                        };
                        if !warm_only && runtime.l1.is_enabled() {
                            runtime.admit_l1_page(&id, page, bytes.into_bytes());
                        }
                        // Keep pressure handling owned by the worker too: cancellation
                        // must not leave a completed admission above capacity.
                        drop(_gate);
                        let superseded = runtime.lru.superseded_candidates(&id);
                        runtime.unlink_units(superseded, 2).await;
                        runtime.enforce_capacity().await;
                        Ok::<_, anyhow::Error>(())
                    })
                    .await;
                operation.outcome(if result.is_ok() { "success" } else { "error" });
                result
            })
            .await?;
        tracing::trace!(target: "talon_worker::runtime", block = %block, page = page.0, "committed page");
        Ok(())
    }

    /// Admit one page into L1, recording admissions and evictions.
    fn admit_l1_page(&self, block: &BlockId, page: PageIndex, bytes: bytes::Bytes) {
        match self.l1.insert_page(block.clone(), page, bytes) {
            MemoryInsert::Inserted { evicted } => {
                self.metrics.record_l1_admission();
                for victim in evicted {
                    self.metrics.record_l1_eviction();
                    tracing::debug!(
                        target: "talon_worker::runtime", block = %victim.block,
                        page = victim.page.0,
                        tier = "l1",
                        "evicted page"
                    );
                }
                self.refresh_l1_metrics();
            }
            MemoryInsert::Disabled | MemoryInsert::TooLarge => {}
        }
    }
}
