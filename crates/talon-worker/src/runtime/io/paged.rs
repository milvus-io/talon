use super::*;

impl WorkerRuntime {
    /// Serve a block-relative range in paged mode: L1, then per-page L2 files,
    /// then coalesced origin fetches for consecutive absent pages.
    ///
    /// Unlike the whole-block path this never materializes the full block: only
    /// the pages the read actually touches are fetched and committed, so a point
    /// query costs one page rather than 256 MiB of backend traffic and disk.
    pub(super) async fn paged_block_range(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
        known_block_len: Option<u64>,
    ) -> anyhow::Result<bytes::Bytes> {
        self.paged_block_range_inner(request, block, offset, len, known_block_len, false)
            .await
    }

    pub(in crate::runtime) async fn paged_block_range_inner(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
        known_block_len: Option<u64>,
        warm_only: bool,
    ) -> anyhow::Result<bytes::Bytes> {
        let page_size = self
            .paged_page_size()
            .ok_or_else(|| anyhow::anyhow!("paged read on a runtime without a paged store"))?;

        if let Some(size) = known_block_len
            .or_else(|| self.cached_object_len(&request.object, &block.version))
            .filter(|size| self.accepts_small(block, *size))
        {
            return self
                .small_object_range(request, block, offset, len, size, warm_only)
                .await;
        }

        // A write-through commits the whole block as one file (read-after-write
        // must hit). Serve such a block from the whole-block store rather than
        // re-fetching it a page at a time from the origin.
        if self.index.is_whole_and_touch(block) {
            if let Some(bytes) = self.cached_block_range(block, offset, len).await? {
                return Ok(bytes);
            }
        }

        // Sized reads and LOAD carry the exact block extent from their caller.
        // Keep that hint request-local: publishing it as the object's current version would
        // incorrectly affect unversioned reads and other blocks.
        let block_len = match known_block_len {
            Some(len) => len,
            None => self.block_len(&request.object, block).await?,
        };
        let len = available_range_len(block_len, offset, len)?;
        if len == 0 {
            return Ok(bytes::Bytes::new());
        }

        let pages = touched_pages(offset, len, page_size);
        let mut page_slots: Vec<Option<(bytes::Bytes, bool)>> = vec![None; pages.len()];
        let mut followers = Vec::new();
        let mut leader_runs = Vec::new();
        let mut leader_run = Vec::new();

        // Probe every page first. Consecutive misses for which this request owns
        // the page-level in-flight markers form one backend range fetch. A hit
        // or a page another request is already loading breaks the run: fetching
        // across either would redownload resident/in-flight data.
        for (slot, page) in pages.iter().copied().enumerate() {
            if let Some(bytes) = self.cached_page(block, page, block_len).await? {
                if !leader_run.is_empty() {
                    leader_runs.push(std::mem::take(&mut leader_run));
                }
                page_slots[slot] = Some((bytes, true));
                continue;
            }

            let key = LoadKey::Page(block.clone(), page);
            let admission = self.inflight.admit_flight(key);
            match admission {
                Ok(guard) => leader_run.push((slot, page, guard)),
                Err(flight) => {
                    if !leader_run.is_empty() {
                        leader_runs.push(std::mem::take(&mut leader_run));
                    }
                    followers.push((slot, page, flight));
                }
            }
        }
        if !leader_run.is_empty() {
            leader_runs.push(leader_run);
        }

        // Each run owns distinct page-level guards, so its backend fetch and
        // page commits can proceed independently. Keep a run's guards alive
        // until its commits complete, then release them so same-page followers
        // can use the cache. Drain all started runs even after an error: a
        // dropped future can otherwise release its guards while an already
        // spawned blocking page write is still finishing.
        let mut leader_runs = leader_runs.into_iter();
        let mut pending = FuturesUnordered::new();
        let mut first_error = None;
        loop {
            while pending.len() < self.current_paged_miss_run_concurrency() {
                let Some(leader_run) = leader_runs.next() else {
                    break;
                };
                pending.push(async move {
                    let run_pages: Vec<_> = leader_run.iter().map(|(_, page, _)| *page).collect();
                    let fetched = self
                        .fetch_and_commit_pages(
                            request, block, &run_pages, block_len, true, warm_only,
                        )
                        .await;
                    (leader_run, fetched)
                });
            }

            let Some((leader_run, result)) = pending.next().await else {
                break;
            };
            match result {
                Ok(fetched) => {
                    debug_assert_eq!(leader_run.len(), fetched.len());
                    for ((slot, _, _), bytes) in leader_run.iter().zip(fetched) {
                        page_slots[*slot] = Some((bytes, false));
                    }
                }
                Err(error) if first_error.is_none() => first_error = Some(error),
                Err(_) => {}
            }
            drop(leader_run);
        }
        if let Some(error) = first_error {
            return Err(error);
        }

        // A follower never joins the leader's request, but it still preserves
        // the existing same-page de-duplication behavior. If its leader failed,
        // retry that page directly, just as the prior per-page path did.
        for (slot, page, flight) in followers {
            flight.wait().await;
            let entry = match self.cached_page(block, page, block_len).await? {
                Some(bytes) => (bytes, true),
                None => (
                    self.fetch_and_commit_page(request, block, page, block_len)
                        .await?,
                    false,
                ),
            };
            page_slots[slot] = Some(entry);
        }

        if warm_only {
            if page_slots
                .iter()
                .all(|slot| matches!(slot, Some((_, true))))
            {
                self.metrics.record_cache_hit();
            } else {
                self.metrics.record_cache_miss();
            }
            return Ok(bytes::Bytes::new());
        }
        let mut out = bytes::BytesMut::with_capacity(len as usize);
        let mut hit_all = true;
        for (slot, page) in pages.into_iter().enumerate() {
            let page_start = u64::from(page.0) * u64::from(page_size);
            let page_bytes_len = talon_core::page_len(block_len, page_size, page);
            // Intersect the requested window with this page's span.
            let from = offset.max(page_start);
            let to = (offset + len).min(page_start + page_bytes_len);
            if to <= from {
                continue;
            }
            let (page_bytes, hit) = page_slots[slot]
                .take()
                .expect("every touched page was resolved before stitching");
            hit_all &= hit;
            out.extend_from_slice(&slice(&page_bytes, from - page_start, to - from)?);
        }
        if hit_all {
            self.metrics.record_cache_hit();
        } else {
            self.metrics.record_cache_miss();
        }
        Ok(out.freeze())
    }

    /// Fetch one page from the origin and commit it as a per-page file.
    async fn fetch_and_commit_page(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        page: PageIndex,
        block_len: u64,
    ) -> anyhow::Result<bytes::Bytes> {
        let mut pages = self
            .fetch_and_commit_pages(request, block, &[page], block_len, false, false)
            .await?;
        Ok(pages
            .pop()
            .expect("one requested page yields one fetched page"))
    }

    /// Fetch one consecutive run of pages in a single backend range request and
    /// commit each returned page independently to the paged cache.
    pub(in crate::runtime) async fn fetch_and_commit_pages(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        pages: &[PageIndex],
        block_len: u64,
        owns_flight: bool,
        warm_only: bool,
    ) -> anyhow::Result<Vec<bytes::Bytes>> {
        talon_telemetry::observe("talon.refill", "internal", async {
            talon_telemetry::cache_tier("origin");
            talon_telemetry::text("talon.refill.form", "paged");
            if owns_flight && talon_telemetry::is_recording() {
                for page in pages {
                    self.inflight
                        .bind_trace(&LoadKey::Page(block.clone(), *page));
                }
                talon_telemetry::record("talon.refill.pages", pages.len() as u64);
            }
            debug_assert!(!pages.is_empty());
            debug_assert!(
                pages
                    .windows(2)
                    .all(|pair| pair[1].0 == pair[0].0.saturating_add(1)),
                "page fetch runs must be consecutive"
            );
            let page_size = self.paged_page_size().expect("paged store");
            let first = pages[0];
            let last = *pages.last().expect("non-empty page run");
            let page_start = u64::from(first.0) * u64::from(page_size);
            let last_start = u64::from(last.0) * u64::from(page_size);
            let want = last_start
                .checked_add(talon_core::page_len(block_len, page_size, last))
                .and_then(|end| end.checked_sub(page_start))
                .ok_or_else(|| anyhow::anyhow!("paged backend range overflows u64"))?;
            let expected = usize::try_from(want).map_err(|_| {
                anyhow::anyhow!("paged backend range is too large for this platform")
            })?;
            let origin_offset = block.offset.checked_add(page_start)
                .ok_or_else(|| anyhow::anyhow!("paged backend offset overflows u64"))?;
            tracing::info!(
                target: "talon_worker::runtime", req = talon_backend::http::worker_request_id().map(tracing::field::display),
                block_offset = block.offset,
                first_page = first.0,
                last_page = last.0,
                bytes = want,
                "MISS -> backend page fetch"
            );
            talon_telemetry::record("talon.range.offset", origin_offset);
            talon_telemetry::record("talon.range.length", want);
            let started = Instant::now();
            // Same If-Match precondition as the whole-block path: an overwrite
            // between version resolution and this GET must be rejected rather than
            // committing newer bytes under the older version's key (issue #163).
            let paged = self.paged.as_ref().expect("paged store");
            let alignment = paged.direct_alignment();
            let fetch = origin_result(
                self.backend()?.fetch_range_if_match(
                    &request.object,
                    origin_offset,
                    want,
                    (block.version.as_str() != UNCHECKED_VERSION).then_some(&block.version),
                ),
                anyhow::Error::new,
            );
            let fetched = talon_telemetry::observe("talon.origin.fetch", "internal", async {
                if paged.journaled() {
                    talon_uring::Download::capture_paged(
                        alignment,
                        origin_offset,
                        expected,
                        std::num::NonZeroUsize::new(page_size as usize).expect("nonzero page size"),
                        fetch,
                    )
                    .await
                } else {
                    talon_uring::Download::capture(alignment, fetch).await
                }
            })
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

            if bytes.len() != expected {
                anyhow::bail!(
                    "backend returned {} bytes for paged range of {} bytes",
                    bytes.len(),
                    want
                );
            }

            talon_telemetry::record("talon.origin.validated_bytes", bytes.len() as u64);
            talon_telemetry::observe("talon.cache.commit", "internal", async {
                let mut committed = Vec::with_capacity(pages.len());
                let mut cursor = 0_usize;
                let mut writes = FuturesUnordered::new();
                let mut first_error = None;
                for page in pages {
                    let page_len =
                        usize::try_from(talon_core::page_len(block_len, page_size, *page))
                            .map_err(|_| {
                                anyhow::anyhow!("page length is too large for this platform")
                            })?;
                    let end = cursor
                        .checked_add(page_len)
                        .ok_or_else(|| anyhow::anyhow!("paged response offset overflows usize"))?;
                    let page_bytes = bytes.slice(cursor..end);
                    if warm_only {
                        writes.push(self.commit_fetched_page_inner(
                            block,
                            *page,
                            block_len,
                            page_bytes.clone(),
                            true,
                        ));
                        // Bound write-task metadata independently of payload bytes.
                        if writes.len() == 32 {
                            if let Some(Err(error)) = writes.next().await {
                                first_error.get_or_insert(error);
                            }
                        }
                    } else {
                        self.commit_fetched_page(block, *page, block_len, page_bytes.clone())
                            .await?;
                    }
                    if !warm_only {
                        talon_telemetry::record("talon.cache.committed_bytes", end as u64);
                    }
                    committed.push(page_bytes.into_bytes());
                    cursor = end;
                }
                // LOAD pages are disjoint leaders. Drain all writes before releasing
                // the range reservation or its page-level in-flight guards.
                while let Some(result) = writes.next().await {
                    if let Err(error) = result {
                        first_error.get_or_insert(error);
                    }
                }
                if let Some(error) = first_error {
                    return Err(error);
                }
                talon_telemetry::record("talon.cache.committed_bytes", cursor as u64);
                debug_assert_eq!(cursor, bytes.len());
                Ok(committed)
            })
            .await
        })
        .await
    }
}
