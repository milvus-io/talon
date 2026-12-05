use super::*;

/// Whether an error chain carries a backend [`Error::VersionMismatch`], i.e. an
/// `If-Match` precondition failed because the object was overwritten (issue
/// #163). Used to trigger a single re-resolve-and-retry.
fn is_version_mismatch(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<Error>(),
            Some(Error::VersionMismatch { .. })
        )
    })
}

impl WorkerRuntime {
    /// Serve `[offset, offset + len)`, spanning block boundaries as needed.
    ///
    /// A request whose range crosses one or more block boundaries is split into
    /// per-block reads (each a cache hit or a backend miss) and the pieces are
    /// stitched into one contiguous buffer.
    ///
    /// The object's real version (ETag/generation) is resolved via a backend
    /// `head()` and folded into every `BlockId`, so an overwrite at the source
    /// produces distinct keys and the stale cached block is no longer served
    /// (issue #119). A missing/empty version is refused rather than cached under
    /// a placeholder.
    ///
    /// The resolved version is cached per object with a short TTL so a warm read
    /// does not pay a `HEAD` per request, and it is carried as an `If-Match`
    /// precondition into the miss GET so an overwrite inside the TTL window is
    /// caught (`412` → [`Error::VersionMismatch`]) rather than silently commits
    /// newer bytes under the older version's key. On a mismatch the cache is
    /// invalidated and the request is retried once against the freshly-resolved
    /// version (issue #163).
    pub async fn serve_range(&self, request: &RangeRequest) -> anyhow::Result<bytes::Bytes> {
        self.ensure_configured_object(&request.object)?;
        if request.len == 0 {
            return Ok(bytes::Bytes::new());
        }
        // Resolve using the cache first; on a precondition failure (the object
        // was overwritten within the version-cache window) drop the stale entry
        // and retry once against a force-resolved version.
        let stat = self.resolve_object_stat(&request.object, false).await?;
        match self
            .serve_range_at(request, &stat.version, Some(stat.len))
            .await
        {
            Ok(bytes) => Ok(bytes),
            Err(error) if is_version_mismatch(&error) => {
                self.invalidate_version(&request.object);
                let stat = self.resolve_object_stat(&request.object, true).await?;
                self.serve_range_at(request, &stat.version, Some(stat.len))
                    .await
            }
            Err(error) => Err(error),
        }
    }

    /// Serve `[offset, offset + len)`, choosing a zero-copy `sendfile` path when
    /// the whole range lies within a single already-resident block.
    ///
    /// This is the preferred entry point for the data plane: for the common case
    /// (a sub-range read of a cached block) it returns a [`ServeOutcome::Sendfile`]
    /// carrying an open fd over the exact bytes, so the caller streams them with
    /// `sendfile(2)` without ever reading the block into user space or allocating
    /// (issue #179). A cache miss, a boundary-spanning read, or a lost open race
    /// falls back to [`ServeOutcome::Bytes`] via the existing in-memory path.
    ///
    /// Version resolution and the precondition retry mirror [`serve_range`](Self::serve_range):
    /// blocks are keyed by the resolved ETag, and a `412`/`VersionMismatch` inside
    /// the version-cache window re-resolves once (issues #119, #163).
    pub async fn serve(&self, request: &RangeRequest) -> anyhow::Result<ServeOutcome> {
        self.ensure_configured_object(&request.object)?;
        if request.len == 0 {
            return Ok(ServeOutcome::Bytes(bytes::Bytes::new()));
        }
        let stat = self.resolve_object_stat(&request.object, false).await?;
        match self.serve_at(request, &stat.version, Some(stat.len)).await {
            Ok(outcome) => Ok(outcome),
            Err(error) if is_version_mismatch(&error) => {
                self.invalidate_version(&request.object);
                let stat = self.resolve_object_stat(&request.object, true).await?;
                self.serve_at(request, &stat.version, Some(stat.len)).await
            }
            Err(error) => Err(error),
        }
    }

    /// Serve an origin-backed range pinned to the caller's exact source version.
    ///
    /// Unlike [`serve`](Self::serve), this path never switches to the current
    /// source version. A matching resident block remains readable; an origin
    /// miss is fetched with `version` as an `If-Match` precondition. The supplied
    /// total object length sizes pages without HEAD and never refreshes the
    /// current-version cache. A changed source propagates `VersionMismatch`.
    /// The reserved `__talon_unchecked__` token skips ETag matching only;
    /// metadata lookup, range validation and caching retain their usual behavior.
    pub async fn serve_versioned(
        &self,
        request: &RangeRequest,
        version: &Version,
        object_len: u64,
    ) -> anyhow::Result<ServeOutcome> {
        self.ensure_configured_object(&request.object)?;
        if version.0.trim().is_empty() {
            anyhow::bail!("version-pinned range request has an empty source version");
        }
        let end = request
            .offset
            .checked_add(request.len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;
        if end > object_len {
            anyhow::bail!("version-pinned range exceeds supplied object length");
        }
        if request.len == 0 {
            return Ok(ServeOutcome::Bytes(bytes::Bytes::new()));
        }
        self.serve_at(request, version, Some(object_len)).await
    }

    /// Require packed storage, using ordinary reads for objects smaller than 1 MiB.
    /// Larger objects cache precisely one versioned range without page rounding or L1 admission.
    pub async fn serve_exact(
        &self,
        request: &RangeRequest,
        version: &Version,
        object_len: u64,
    ) -> anyhow::Result<ServeOutcome> {
        self.ensure_configured_object(&request.object)?;
        anyhow::ensure!(
            request.len <= talon_core::MAX_EXACT_READ_LEN,
            "exact read exceeds 1 MiB"
        );
        anyhow::ensure!(
            !version.0.trim().is_empty(),
            "exact read requires a source version"
        );
        anyhow::ensure!(
            request
                .offset
                .checked_add(request.len)
                .is_some_and(|end| end <= object_len),
            "exact read exceeds supplied object length"
        );
        let small = self
            .small
            .as_ref()
            .ok_or_else(|| {
                anyhow::anyhow!("exact reads require small-object storage to be enabled")
            })?
            .clone();
        if request.len == 0 {
            return Ok(ServeOutcome::Bytes(bytes::Bytes::new()));
        }
        if object_len < talon_core::MAX_EXACT_READ_LEN {
            return self.serve_at(request, version, Some(object_len)).await;
        }
        let block = BlockId::new(
            request.object.clone(),
            request.offset,
            request.len as u32,
            version.clone(),
        );
        let unit = CacheUnit::ExactRange(block.clone());
        if let Some(handle) = small.get_range(&unit, 0, request.len).await? {
            self.record_l2_hit();
            return Ok(ServeOutcome::Sendfile(handle));
        }
        let runtime = self.clone();
        let request = request.clone();
        self.page_mutations
            .run(async move {
                let key = LoadKey::ExactRange(block.clone());
                loop {
                    if let Some(handle) = small.get_range(&unit, 0, request.len).await? {
                        runtime.record_l2_hit();
                        return Ok(ServeOutcome::Sendfile(handle));
                    }
                    let admission = runtime.inflight.admit_flight(key.clone());
                    let flight = match admission {
                        Err(flight) => flight,
                        Ok(_guard) => {
                            // The preceding leader may have published between lookup and admission.
                            if let Some(handle) = small.get_range(&unit, 0, request.len).await? {
                                runtime.record_l2_hit();
                                return Ok(ServeOutcome::Sendfile(handle));
                            }
                            runtime.metrics.record_cache_miss();
                            let started = Instant::now();
                            let fetched = origin_result(
                                runtime.backend()?.fetch_range_if_match(
                                    &request.object,
                                    request.offset,
                                    request.len,
                                    (block.version.as_str() != UNCHECKED_VERSION)
                                        .then_some(&block.version),
                                ),
                                anyhow::Error::new,
                            )
                            .await;
                            let bytes = match fetched {
                                Ok(bytes) => {
                                    runtime.metrics.record_backend_fetch_success(
                                        bytes.len() as u64,
                                        started.elapsed(),
                                    );
                                    bytes
                                }
                                Err(error) => {
                                    runtime
                                        .metrics
                                        .record_backend_fetch_error(started.elapsed());
                                    return Err(error);
                                }
                            };
                            anyhow::ensure!(
                                bytes.len() as u64 == request.len,
                                "short exact range fetch"
                            );
                            let state = runtime.page_lifecycle.block(&block);
                            let gate = state.lock().await;
                            small.put(&unit, bytes.clone()).await?;
                            small.track_access(&unit)?;
                            let _pin = runtime.lru.pin_guard(unit.clone());
                            drop(gate);
                            drop(state);
                            runtime.enforce_capacity().await;
                            return Ok(ServeOutcome::Bytes(bytes));
                        }
                    };
                    flight.wait().await;
                }
            })
            .await
    }

    /// Serve a versioned range only from resident cache state.
    ///
    /// Unlike [`serve`](Self::serve), this path neither resolves metadata nor
    /// fetches from `BackendStore`. A partially resident multi-block/page request is
    /// a complete miss; no prefix is returned.
    pub async fn serve_cached(&self, request: &CachedRangeRequest) -> anyhow::Result<bytes::Bytes> {
        self.ensure_configured_object(&request.object)?;
        if request.len == 0 {
            return Ok(bytes::Bytes::new());
        }
        if request.len > u64::from(MAX_PAYLOAD_LEN) {
            anyhow::bail!(
                "cache-only range length {} exceeds response frame limit {}",
                request.len,
                MAX_PAYLOAD_LEN
            );
        }
        let end = request
            .offset
            .checked_add(request.len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;
        let block_size = u64::from(self.block_size);
        let mut output = bytes::BytesMut::with_capacity(request.len as usize);
        let mut cursor = request.offset;
        while cursor < end {
            let block = self.block_for(&request.object, cursor, &request.version);
            let offset = cursor - block.offset;
            let take = (block.offset + block_size).min(end) - cursor;
            let Some(meta) = self.index.summary(&block) else {
                return Err(CacheMiss.into());
            };
            let piece = match meta.shape {
                BlockShape::Whole => self
                    .cached_block_range(&block, offset, take)
                    .await?
                    .ok_or(CacheMiss)?,
                BlockShape::Paged { page_size } => {
                    let available = available_range_len(meta.len, offset, take)?;
                    if available != take {
                        return Err(CacheMiss.into());
                    }
                    let mut piece = bytes::BytesMut::with_capacity(take as usize);
                    for page in touched_pages(offset, take, page_size) {
                        let page_start = u64::from(page.0) * u64::from(page_size);
                        let page_len = talon_core::page_len(meta.len, page_size, page);
                        let from = offset.max(page_start);
                        let to = (offset + take).min(page_start + page_len);
                        if to <= from {
                            continue;
                        }
                        let bytes = self
                            .cached_page(&block, page, meta.len)
                            .await?
                            .ok_or(CacheMiss)?;
                        piece.extend_from_slice(&slice(&bytes, from - page_start, to - from)?);
                    }
                    self.metrics.record_cache_hit();
                    piece.freeze()
                }
            };
            if piece.len() != take as usize {
                return Err(CacheMiss.into());
            }
            output.extend_from_slice(&piece);
            cursor += take;
        }
        debug_assert_eq!(request.len as usize, output.len());
        Ok(output.freeze())
    }

    /// The single-resolved-version body of [`serve`](Self::serve).
    ///
    /// Tries the zero-copy fast path: if the request lies within one block and
    /// that block is already resident, open an fd over the exact sub-range and
    /// return [`ServeOutcome::Sendfile`]. Anything else (miss, boundary span)
    /// falls through to [`serve_range_at`](Self::serve_range_at) and returns [`ServeOutcome::Bytes`].
    pub(in crate::runtime) async fn serve_at(
        &self,
        request: &RangeRequest,
        version: &Version,
        object_len: Option<u64>,
    ) -> anyhow::Result<ServeOutcome> {
        let block_size = self.block_size as u64;
        let end = request
            .offset
            .checked_add(request.len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;
        let start_block = (request.offset / block_size) * block_size;

        // With L1 enabled, use the page-granular byte path. With L1 disabled,
        // preserve the whole-block L2 sendfile fast path.
        if end <= start_block + block_size {
            let block = self.block_for(&request.object, request.offset, version);
            let offset_in_block = request.offset - block.offset;
            let known_len = object_len.or_else(|| self.cached_object_len(&request.object, version));
            if let Some(size) = known_len.filter(|size| self.accepts_small(&block, *size)) {
                if let Some(small) = self.small.as_ref().filter(|_| !self.l1.is_enabled()) {
                    if let Some((loc, len)) = small
                        .read_location(&block, |len| {
                            available_range_len(len, offset_in_block, request.len)
                        })
                        .await?
                    {
                        let handle = loc.range(offset_in_block, len)?;
                        self.record_l2_hit();
                        return Ok(ServeOutcome::Sendfile(handle));
                    }
                }
                return Ok(ServeOutcome::Bytes(
                    self.small_object_range(
                        request,
                        &block,
                        offset_in_block,
                        request.len,
                        size,
                        false,
                    )
                    .await?,
                ));
            }
            // Paged mode: pages live in their own files, so a read spanning N
            // pages is N contiguous runs. Each run is still `sendfile`-able, so
            // serve the whole span zero-copy rather than stitching pages in
            // userspace.
            //
            // With L1 on, this is only safe when every covered page is already
            // L1-resident: the byte path is what admits pages into L1, and
            // sendfile never brings bytes through userspace to admit. Serving a
            // non-resident page here would silently stop populating L1.
            //
            // Size is deliberately not a factor. A per-request latency
            // benchmark makes sendfile look like a loss for small L1-resident
            // reads, but that only holds at concurrency 1: the copy competes
            // for memory bandwidth, so the byte path stops scaling while
            // sendfile keeps going. At 64 connections a 4 KiB straddling read
            // serves 40.5k rps zero-copy vs 21.9-38.8k copied, and the
            // zero-copy figure is far more stable run to run.
            if let Some(paged) = &self.paged {
                let page_size = u64::from(paged.page_size());
                let first = PageIndex((offset_in_block / page_size) as u32);
                let last = PageIndex(((offset_in_block + request.len - 1) / page_size) as u32);
                let l1_ok = !self.l1.is_enabled()
                    || (first.0..=last.0).all(|p| self.l1.contains_page(&block, PageIndex(p)));
                let state = (request.len > 0 && l1_ok)
                    .then(|| {
                        self.index
                            .page_reads_and_touch_at(&block, first, PageIndex(last.0 + 1))
                    })
                    .flatten();
                if let Some((disk_id, read)) = state {
                    match paged
                        .get_range_at(&block, disk_id, offset_in_block, request.len)
                        .await
                    {
                        Ok(handles) if !handles.is_empty() => {
                            let served: u64 = handles.iter().map(|h| h.len).sum();
                            // Only take the fast path when the handles cover the
                            // request exactly; a short cover means we raced an
                            // eviction, so fall through and re-fetch.
                            if served == request.len {
                                let now = self.page_access_time();
                                read.record_access_and_release(now);
                                self.metrics.record_l2_hit();
                                talon_telemetry::cache_tier("l2");
                                self.metrics.record_cache_hit();
                                tracing::debug!(
                                    target: "talon_worker::runtime", block = %block,
                                    first_page = first.0,
                                    pages = handles.len(),
                                    tier = "l2",
                                    "HIT (sendfile)"
                                );
                                return Ok(if handles.len() == 1 {
                                    let mut handles = handles;
                                    ServeOutcome::Sendfile(handles.pop().expect("one handle"))
                                } else {
                                    ServeOutcome::SendfileMany(handles)
                                });
                            }
                        }
                        // Lost the race with page eviction, or an absent page;
                        // fall through to the byte path, which re-fetches.
                        Ok(_) | Err(_) => {}
                    }
                }
            }
            if self.l1.is_enabled() {
                return Ok(ServeOutcome::Bytes(
                    self.block_range_bytes(
                        request,
                        &block,
                        offset_in_block,
                        request.len,
                        object_len,
                    )
                    .await?,
                ));
            }
            if let Some(disk_id) = self.index.whole_and_touch(&block) {
                // Open an fd over exactly the requested window. This can fail if
                // the block was evicted between the presence check and the open
                // (a benign race); fall through to the byte path in that case.
                match self
                    .store
                    .get_range_at(&block, disk_id, offset_in_block, request.len)
                    .await
                {
                    // The whole-block store returns exactly one handle spanning
                    // the requested window.
                    Ok(mut handles) if handles.len() == 1 => {
                        let handle = handles.pop().expect("one handle");
                        self.record_l2_hit();
                        tracing::debug!(target: "talon_worker::runtime", block = %block, tier = "l2", "HIT (sendfile)");
                        return Ok(ServeOutcome::Sendfile(handle));
                    }
                    Ok(_) | Err(_) => {
                        // Lost the race with eviction, or an unexpected multi-handle
                        // result; serve via the byte path (which re-fetches if
                        // still absent).
                    }
                }
            }

            return Ok(ServeOutcome::Bytes(
                self.block_range_bytes(request, &block, offset_in_block, request.len, object_len)
                    .await?,
            ));
        }

        // Fallback: miss or boundary-spanning read → in-memory bytes.
        let bytes = self.serve_range_at(request, version, object_len).await?;
        Ok(ServeOutcome::Bytes(bytes))
    }

    /// Serve `[offset, offset + len)` against an already-resolved `version`.
    ///
    pub(in crate::runtime) async fn serve_range_at(
        &self,
        request: &RangeRequest,
        version: &Version,
        object_len: Option<u64>,
    ) -> anyhow::Result<bytes::Bytes> {
        let block_size = self.block_size as u64;
        let end = request
            .offset
            .checked_add(request.len)
            .ok_or_else(|| anyhow::anyhow!("range offset+len overflows u64"))?;

        // Fast path: the whole range lies within a single block. Keeps the
        // common case allocation-free (returns the per-block slice directly).
        let start_block = (request.offset / block_size) * block_size;
        if end <= start_block + block_size {
            let block = self.block_for(&request.object, request.offset, version);
            let offset_in_block = request.offset - block.offset;
            return self
                .block_range_bytes(request, &block, offset_in_block, request.len, object_len)
                .await;
        }

        // Slow path: stitch across blocks.
        let mut out = bytes::BytesMut::with_capacity(request.len as usize);
        let mut cursor = request.offset;
        while cursor < end {
            let block = self.block_for(&request.object, cursor, version);
            let offset_in_block = cursor - block.offset;
            let block_end = block.offset + block_size;
            let take = block_end.min(end) - cursor;
            let piece = self
                .block_range_bytes(request, &block, offset_in_block, take, object_len)
                .await?;
            // A block that returned fewer bytes than its share means the object
            // ends inside it; stop rather than silently returning a short read.
            let short = piece.len() < take as usize;
            out.extend_from_slice(&piece);
            if short {
                break;
            }
            cursor += take;
        }
        Ok(out.freeze())
    }
    /// Return one block-relative range, using L1 pages, then an aligned L2 read,
    /// then a whole-block origin fill.
    ///
    /// Concurrent misses for the same block are deduplicated: the first caller
    /// (the leader, holding an `InFlightGuard`) performs the backend fetch; the
    /// rest wait for it and then serve from the now-warm cache, so N concurrent
    /// misses trigger a single backend fetch instead of N (issue #113). The
    /// guard clears the in-flight marker on drop, so a cancelled or panicking
    /// leader can never orphan the key and hang the waiters (issue #162).
    async fn block_range_bytes(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
        object_len: Option<u64>,
    ) -> anyhow::Result<bytes::Bytes> {
        let known_len =
            object_len.or_else(|| self.cached_object_len(&request.object, &block.version));
        if let Some(size) = known_len.filter(|size| self.accepts_small(block, *size)) {
            return self
                .small_object_range(request, block, offset, len, size, false)
                .await;
        }
        if self.paged.is_some() {
            return self
                .paged_block_range(
                    request,
                    block,
                    offset,
                    len,
                    object_len.map(|size| {
                        size.saturating_sub(block.offset)
                            .min(u64::from(self.block_size))
                    }),
                )
                .await;
        }
        if let Some(bytes) = self.cached_block_range(block, offset, len).await? {
            return Ok(bytes);
        }

        self.metrics.record_cache_miss();
        self.load_block_range(request, block, offset, len).await
    }

    /// Load one block after both L1 and L2 have missed.
    async fn load_block_range(
        &self,
        request: &RangeRequest,
        block: &BlockId,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<bytes::Bytes> {
        let key = LoadKey::Whole(block.clone());
        let admission = self.inflight.admit_flight(key.clone());
        match admission {
            Ok(guard) => {
                // Leader: fetch and commit; the guard wakes waiters on drop
                // (including on cancellation/panic).
                let result = self.fetch_and_commit(request, block, true).await;
                drop(guard);
                let bytes = result?;
                self.range_from_fetched(block, bytes, offset, len)
            }
            Err(flight) => {
                // A peer is already fetching this block; wait for it and serve
                // from cache rather than issuing a duplicate backend fetch.
                flight.wait().await;
                if let Some(bytes) = self.cached_block_range(block, offset, len).await? {
                    return Ok(bytes);
                }
                // The leader's load failed (marker cleared, block still absent).
                // Try to become the leader ourselves.
                let admission = self.inflight.admit_flight(key.clone());
                match admission {
                    Ok(guard) => {
                        let result = self.fetch_and_commit(request, block, true).await;
                        drop(guard);
                        let bytes = result?;
                        self.range_from_fetched(block, bytes, offset, len)
                    }
                    Err(flight) => {
                        // Another peer already restarted the load; wait once
                        // more, then, if still absent, fetch without holding
                        // admission to avoid an unbounded wait loop.
                        flight.wait().await;
                        if let Some(bytes) = self.cached_block_range(block, offset, len).await? {
                            return Ok(bytes);
                        }
                        let bytes = self.fetch_and_commit(request, block, false).await?;
                        self.range_from_fetched(block, bytes, offset, len)
                    }
                }
            }
        }
    }
}
