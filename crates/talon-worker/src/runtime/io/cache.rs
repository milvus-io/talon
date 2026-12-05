use super::*;

impl WorkerRuntime {
    pub(in crate::runtime) fn accepts_small(&self, id: &BlockId, len: u64) -> bool {
        self.small
            .as_ref()
            .is_some_and(|small| small.accepts(id, len))
    }

    /// Management scans include each store's own residency directory. This is
    /// never a substitute for the locator lookup used by the read path.
    #[cfg(test)]
    pub(in crate::runtime) fn contains_block(&self, block: &BlockId) -> bool {
        self.small
            .as_ref()
            .is_some_and(|s| s.contains(block) || s.contains(&CacheUnit::ExactRange(block.clone())))
            || self.index.summary(block).is_some()
    }
    pub(in crate::runtime) async fn delete_whole(&self, block: &BlockId) -> talon_core::Result<()> {
        if let Some(small) = self.small.as_ref().filter(|s| s.contains(block)) {
            small.delete(block).await?;
            return Ok(());
        }
        self.store.delete(block).await
    }

    /// Drop stale metadata after an index-hit/file-miss eviction race.
    pub(in crate::runtime) async fn forget_missing_l2_parent(
        &self,
        block: &BlockId,
        disk_id: Option<DiskId>,
    ) -> talon_core::Result<()> {
        let runtime = self.clone();
        let id = block.clone();
        self.page_mutations
            .run(async move {
                let state = runtime.page_lifecycle.block(&id);
                let gate = state.lock().await;
                let removed = if runtime.index.whole_and_touch(&id) != Some(disk_id) {
                    Ok(false)
                } else if runtime.index.uses_catalog() {
                    runtime.store.retire_if_missing(&id, disk_id).await
                } else {
                    runtime.store.contains(&id).await.map(|present| {
                        if !present {
                            runtime.index.remove(&id);
                        }
                        !present
                    })
                };
                if let Ok(true) = removed {
                    runtime.invalidate_l1(&id);
                    runtime.lru.remove(&CacheUnit::Whole(id.clone()));
                    tracing::debug!(target: "talon_worker::runtime", block = %id, "discarded stale L2 index entry after file miss");
                }
                drop(gate);
                drop(state);
                removed.map(|_| ())
            })
            .await
    }

    fn page_window(&self, offset: u64, len: u64, block_len: u64) -> anyhow::Result<(u64, u64)> {
        if len == 0 {
            return Ok((offset, 0));
        }
        let page_size = self.l1.page_size_bytes();
        let end = offset
            .checked_add(len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;
        let start = (offset / page_size) * page_size;
        let aligned_end = end
            .div_ceil(page_size)
            .saturating_mul(page_size)
            .min(block_len);
        Ok((start, aligned_end.saturating_sub(start)))
    }

    /// Split an aligned byte window into pages and publish L1 residency changes.
    pub(in crate::runtime) fn admit_l1_pages(
        &self,
        block: &BlockId,
        start: u64,
        bytes: bytes::Bytes,
    ) {
        self.admit_l1_pages_inner(block, start, bytes, false);
    }

    fn admit_l1_pages_inner(&self, block: &BlockId, start: u64, bytes: bytes::Bytes, detach: bool) {
        if !self.l1.is_enabled() || bytes.is_empty() {
            return;
        }
        let page_size = self.l1.page_size_bytes();
        debug_assert_eq!(start % page_size, 0);
        let first_page = start / page_size;
        let mut chunk_start = 0_usize;
        let Ok(page_size_usize) = usize::try_from(page_size) else {
            return;
        };
        let mut relative = 0_u64;
        while chunk_start < bytes.len() {
            let chunk_end = (chunk_start + page_size_usize).min(bytes.len());
            let page_number = first_page + relative;
            let Ok(page_number) = u32::try_from(page_number) else {
                break;
            };
            match self.l1.insert_page(
                block.clone(),
                PageIndex(page_number),
                if detach {
                    // Packed reads validate the entire object. Each cached page
                    // must own only the bytes charged to that page, even after
                    // its siblings are evicted.
                    bytes::Bytes::copy_from_slice(&bytes[chunk_start..chunk_end])
                } else {
                    bytes.slice(chunk_start..chunk_end)
                },
            ) {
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
                }
                MemoryInsert::Disabled | MemoryInsert::TooLarge => {}
            }
            chunk_start = chunk_end;
            relative += 1;
        }
        self.refresh_l1_metrics();
    }

    pub(in crate::runtime) fn range_from_fetched(
        &self,
        block: &BlockId,
        bytes: bytes::Bytes,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<bytes::Bytes> {
        let len = available_range_len(bytes.len() as u64, offset, len)?;
        let packed = self.accepts_small(block, bytes.len() as u64);
        if self.l1.is_enabled() && len > 0 {
            let (page_start, page_len) = self.page_window(offset, len, bytes.len() as u64)?;
            let pages = slice(&bytes, page_start, page_len)?;
            self.admit_l1_pages_inner(block, page_start, pages, packed);
        }
        let requested = slice(&bytes, offset, len)?;
        if packed && len < bytes.len() as u64 {
            Ok(bytes::Bytes::copy_from_slice(&requested))
        } else {
            Ok(requested)
        }
    }

    pub(in crate::runtime) fn invalidate_l1(&self, block: &BlockId) {
        if !self.l1.remove_block(block).is_empty() {
            self.refresh_l1_metrics();
        }
    }

    /// Fetch a block from the backend and commit it to the local cache.
    pub(in crate::runtime) async fn fetch_and_commit(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        owns_flight: bool,
    ) -> anyhow::Result<bytes::Bytes> {
        talon_telemetry::observe("talon.refill", "internal", async {
            talon_telemetry::cache_tier("origin");
            talon_telemetry::text("talon.refill.form", "whole");
            talon_telemetry::record("talon.range.offset", block.offset);
            talon_telemetry::record("talon.range.length", self.block_size as u64);
            if owns_flight {
                self.inflight.bind_trace(&LoadKey::Whole(block.clone()));
            }
            tracing::info!(
                target: "talon_worker::runtime", req = talon_backend::http::worker_request_id().map(tracing::field::display),
                block_offset = block.offset,
                "MISS -> backend fetch"
            );
            let started = Instant::now();
            // Carry the resolved version as an If-Match precondition so an overwrite
            // between version resolution and this GET is rejected (412) rather than
            // committing newer bytes under the older version's key (issue #163).
            let fetched = talon_telemetry::observe(
                "talon.origin.fetch",
                "internal",
                talon_uring::Download::capture(
                    self.store.direct_alignment(),
                    origin_result(
                        self.backend()?.fetch_range_if_match(
                            &request.object,
                            block.offset,
                            self.block_size as u64,
                            (block.version.as_str() != UNCHECKED_VERSION).then_some(&block.version),
                        ),
                        anyhow::Error::new,
                    ),
                ),
            )
            .await;
            let bytes = match fetched {
                Ok(bytes) => {
                    self.metrics
                        .record_backend_fetch_success(bytes.len() as u64, started.elapsed());
                    bytes
                }
                Err(error) => {
                    self.metrics.record_backend_fetch_error(started.elapsed());
                    return Err(error);
                }
            };

            talon_telemetry::record("talon.origin.validated_bytes", bytes.len() as u64);
            self.commit_cached_block(block, bytes.clone()).await?;
            Ok(bytes.into_bytes())
        })
        .await
    }

    pub(in crate::runtime) async fn commit_cached_block(
        &self,
        block: &BlockId,
        bytes: impl Into<talon_uring::Payload>,
    ) -> anyhow::Result<()> {
        let bytes = bytes.into();
        let len = bytes.len() as u64;
        let runtime = self.clone();
        let id = block.clone();
        let operation = talon_telemetry::Operation::new(
            "talon.cache.commit",
            "internal",
            talon_telemetry::TraceParent::Inherit,
        );
        self.page_mutations
            .run(async move {
                let result = operation
                    .scope(async move {
                        let state = runtime.page_lifecycle.block(&id);
                        let gate = state.lock().await;
                        let independent = runtime.accepts_small(&id, len);
                        if independent && runtime.index.summary(&id).is_some() {
                            anyhow::bail!(
                                "small admission conflicts with ordinary store residency for {id}"
                            );
                        }
                        if !independent
                            && runtime
                                .small
                                .as_ref()
                                .is_some_and(|small| small.contains(&id))
                        {
                            anyhow::bail!(
                                "block admission conflicts with small store residency for {id}"
                            );
                        }
                        // Keep same-version paged residency and complete the admission
                        // even when the original requester stops waiting.
                        let paged = state.has_pages();
                        if paged {
                            drop(gate);
                            let size = runtime.paged_page_size().expect("paged state");
                            for (page, start) in (0..bytes.len()).step_by(size as usize).enumerate()
                            {
                                let end = (start + size as usize).min(bytes.len());
                                runtime
                                    .commit_fetched_page(
                                        &id,
                                        PageIndex(page as u32),
                                        len,
                                        bytes.slice(start..end),
                                    )
                                    .await?;
                            }
                            talon_telemetry::record("talon.cache.committed_bytes", len);
                            return Ok::<_, anyhow::Error>(());
                        }
                        let unit = CacheUnit::Whole(id.clone());
                        if independent {
                            runtime
                                .small
                                .as_ref()
                                .expect("small store enabled")
                                .put(&id, bytes.into_bytes())
                                .await?;
                            runtime.small.as_ref().unwrap().track_access(&id)?;
                        } else {
                            let (allocated, disk_id) =
                                runtime.store.put_payload(&id, bytes).await?;
                            if !runtime.index.uses_catalog() {
                                runtime.index.commit_allocated_at(
                                    BlockMeta {
                                        id: id.clone(),
                                        form: BlockForm::Whole,
                                        len,
                                    },
                                    Some(disk_id),
                                    [(None, allocated)],
                                );
                            }
                        }
                        talon_telemetry::record("talon.cache.committed_bytes", len);
                        // Pin before releasing the gate used by candidate validation.
                        let _pin = if !independent && runtime.index.uses_catalog() {
                            runtime
                                .index
                                .compact_pin_guard(&unit)
                                .map(crate::eviction::LruPin::compact)
                        } else {
                            runtime.lru.pin_guard(unit)
                        };
                        drop(gate);
                        drop(state);
                        let superseded = runtime.lru.superseded_candidates(&id);
                        runtime.unlink_units(superseded, 2).await;
                        runtime.enforce_capacity().await;
                        if !independent && !runtime.l1.remove_superseded(&id).is_empty() {
                            runtime.refresh_l1_metrics();
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await;
                operation.outcome(if result.is_ok() { "success" } else { "error" });
                result
            })
            .await?;
        tracing::info!(target: "talon_worker::runtime", block = %block, bytes = len, "committed block");
        Ok(())
    }

    /// Validate a gateway cache admission before its raw body is read.
    pub fn validate_cached_block_admission(
        &self,
        request: &CachedBlockPutRequest,
    ) -> anyhow::Result<()> {
        self.ensure_configured_object(&request.block.object)?;
        let block_size = u64::from(self.block_size);
        if request.block.block_size != self.block_size {
            anyhow::bail!(
                "admission block size {} does not match worker block size {}",
                request.block.block_size,
                self.block_size
            );
        }
        if request.block.offset % block_size != 0 {
            anyhow::bail!(
                "admission block offset {} is not aligned",
                request.block.offset
            );
        }
        if request.block.offset >= request.object_len {
            anyhow::bail!(
                "admission block offset {} is outside object length {}",
                request.block.offset,
                request.object_len
            );
        }
        let expected = block_size.min(request.object_len - request.block.offset);
        if request.body_len != expected {
            anyhow::bail!(
                "admission body length {} does not match complete block length {}",
                request.body_len,
                expected
            );
        }
        Ok(())
    }

    /// Admit one complete versioned block without fetching from the backend.
    pub async fn admit_cached_block(
        &self,
        request: &CachedBlockPutRequest,
        body: bytes::Bytes,
    ) -> anyhow::Result<()> {
        self.validate_cached_block_admission(request)?;
        if body.len() as u64 != request.body_len {
            anyhow::bail!(
                "admission body length changed: expected {}, received {}",
                request.body_len,
                body.len()
            );
        }
        self.commit_cached_block(&request.block, body).await
    }

    /// Small objects are fetched whole even for a range read. Never infer an
    /// object's size from the requested range length.
    pub(in crate::runtime) async fn small_object_range(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
        object_len: u64,
        warm_only: bool,
    ) -> anyhow::Result<bytes::Bytes> {
        let len = available_range_len(object_len, offset, len)?;
        if warm_only && self.load_range_cached(block, 0, object_len, object_len) {
            return Ok(bytes::Bytes::new());
        }
        if !warm_only {
            if let Some(bytes) = self.cached_small_range(block, offset, len).await? {
                return Ok(bytes);
            }
        }
        let runtime = self.clone();
        let request = request.clone();
        let block = block.clone();
        self.page_mutations
            .run(async move {
                let key = LoadKey::Whole(block.clone());
                loop {
                    if warm_only && runtime.load_range_cached(&block, 0, object_len, object_len) {
                        return Ok(bytes::Bytes::new());
                    }
                    if !warm_only {
                        if let Some(bytes) = runtime.cached_small_range(&block, offset, len).await?
                        {
                            return Ok(bytes);
                        }
                    }
                    let admission = runtime.inflight.admit_flight(key.clone());
                    let flight = match admission {
                        Err(flight) => flight,
                        Ok(_guard) => {
                            runtime.metrics.record_cache_miss();
                            let started = Instant::now();
                            let result = origin_result(
                                runtime.backend()?.fetch_range_if_match(
                                    &request.object,
                                    0,
                                    object_len,
                                    (block.version.as_str() != UNCHECKED_VERSION)
                                        .then_some(&block.version),
                                ),
                                anyhow::Error::new,
                            )
                            .await;
                            let bytes = match result {
                                Ok(bytes) => {
                                    runtime.metrics.record_backend_fetch_success(
                                        bytes.len() as u64,
                                        started.elapsed(),
                                    );
                                    bytes
                                }
                                Err(e) => {
                                    runtime
                                        .metrics
                                        .record_backend_fetch_error(started.elapsed());
                                    return Err(e);
                                }
                            };
                            anyhow::ensure!(
                                bytes.len() as u64 == object_len,
                                "short small object fetch"
                            );
                            runtime.commit_cached_block(&block, bytes.clone()).await?;
                            if warm_only {
                                return Ok(bytes::Bytes::new());
                            }
                            return runtime.range_from_fetched(&block, bytes, offset, len);
                        }
                    };
                    flight.wait().await;
                }
            })
            .await
    }

    /// Return a block range from the local cache if its L2 parent is resident.
    pub(in crate::runtime) async fn cached_block_range(
        &self,
        block: &BlockId,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<Option<bytes::Bytes>> {
        let Some(meta) = self.index.summary_and_touch(block) else {
            if self.l1.is_enabled() {
                self.metrics.record_l1_miss();
            }
            self.metrics.record_l2_miss();
            return Ok(None);
        };
        if !matches!(meta.shape, BlockShape::Whole) {
            self.metrics.record_l2_miss();
            return Ok(None);
        }
        let disk_id = meta.disk_id;
        let len = available_range_len(meta.len, offset, len)?;
        if self.l1.is_enabled() {
            match self.l1.get_range(block, offset, len) {
                Some(bytes) => {
                    self.metrics.record_l1_hit();
                    talon_telemetry::cache_tier("l1");
                    self.metrics.record_cache_hit();
                    tracing::debug!(target: "talon_worker::runtime", block = %block, offset, len, tier = "l1", "HIT");
                    return Ok(Some(bytes));
                }
                None => {
                    self.metrics.record_l1_miss();
                }
            }
        }

        self.record_l2_hit();
        tracing::debug!(target: "talon_worker::runtime", block = %block, offset, len, tier = "l2", "HIT");
        if !self.l1.is_enabled() {
            let bytes = match self
                .store
                .get_range_bytes_at(block, disk_id, offset, len)
                .await
            {
                Ok(bytes) => bytes,
                Err(Error::NotFound(_)) => {
                    self.forget_missing_l2_parent(block, disk_id).await?;
                    return Ok(None);
                }
                Err(error) => {
                    return Err(anyhow::anyhow!("read committed block range: {error}"));
                }
            };
            return Ok(Some(bytes));
        }

        let (page_start, page_len) = self.page_window(offset, len, meta.len)?;
        let pages = match self
            .store
            .get_range_bytes_at(block, disk_id, page_start, page_len)
            .await
        {
            Ok(bytes) => bytes,
            Err(Error::NotFound(_)) => {
                self.forget_missing_l2_parent(block, disk_id).await?;
                return Ok(None);
            }
            Err(error) => return Err(anyhow::anyhow!("read committed L2 pages: {error}")),
        };
        self.admit_l1_pages(block, page_start, pages.clone());
        Ok(Some(slice(&pages, offset - page_start, len)?))
    }

    pub(in crate::runtime) async fn cached_small_range(
        &self,
        block: &BlockId,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<Option<bytes::Bytes>> {
        let Some(small) = self.small.as_ref() else {
            return Ok(None);
        };
        if self.l1.is_enabled() {
            let Some(len) = small.touch_entry(block, |payload_len| {
                available_range_len(payload_len, offset, len)
            })?
            else {
                return Ok(None);
            };
            if let Some(bytes) = self.l1.get_range(block, offset, len) {
                self.metrics.record_l1_hit();
                talon_telemetry::cache_tier("l1");
                self.metrics.record_cache_hit();
                return Ok(Some(bytes));
            }
            self.metrics.record_l1_miss();
        }
        let Some((loc, len)) = small
            .read_location(block, |payload_len| {
                available_range_len(payload_len, offset, len)
            })
            .await?
        else {
            return Ok(None);
        };
        self.record_l2_hit();
        let bytes = loc.read().await?;
        self.range_from_fetched(block, bytes, offset, len).map(Some)
    }
}
