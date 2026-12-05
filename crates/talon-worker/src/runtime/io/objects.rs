use super::*;

/// Maximum number of objects that can be returned by one non-paginated
/// `ListObjects` control request.
pub(in crate::runtime) const MAX_LIST_OBJECTS: usize = 10_000;

/// Maximum backend pages drained by one non-paginated `ListObjects` request.
pub(in crate::runtime) const MAX_LIST_PAGES: usize = 20;

/// Objects requested per backend page.
const LIST_PAGE_SIZE: u32 = 1000;
/// Ensure a successful listing reply can cross the control-plane transport.
///
/// The transport reader rejects control payloads above 1 MiB. Check the exact
/// codec output here so the worker can return a small, actionable `Ack(false)`
/// instead of writing a frame that every conforming client must reject.
fn ensure_listing_fits_control_frame(
    prefix: &str,
    entries: &[(String, u64)],
) -> anyhow::Result<()> {
    let message = ControlMessage::ObjectList {
        entries: entries
            .iter()
            .map(|(path, size)| ObjectEntry {
                path: path.clone(),
                size: *size,
            })
            .collect(),
    };
    let encoded = codec::encode(0, &message)
        .map_err(|error| anyhow::anyhow!("encode listing response for {prefix:?}: {error}"))?;
    let payload_len = encoded.len().saturating_sub(HEADER_LEN);
    if payload_len > MAX_CONTROL_PAYLOAD_LEN as usize {
        anyhow::bail!(
            "listing {prefix:?} requires a {payload_len}-byte control response, exceeding the \
             {MAX_CONTROL_PAYLOAD_LEN}-byte transport limit; narrow the namespace prefix"
        );
    }
    Ok(())
}

impl WorkerRuntime {
    /// List objects under a mount-relative prefix (#332).
    ///
    /// `prefix` is a namespace path like `az/container/dir`: the first segment
    /// selects the backend, the second the bucket/container, and the rest is a
    /// key prefix. Returned paths are in the same namespace, so a client can
    /// feed them straight back to `read`.
    ///
    /// Pages are drained here rather than exposed to the client: the control
    /// protocol has no cursor, and adding one would be a wire change. Object,
    /// page, and encoded-response limits bound the operation. Hitting any limit
    /// is an error: returning a partial success would mount an apparently
    /// healthy but incomplete namespace.
    pub async fn list_objects(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        let trimmed = prefix.trim_start_matches('/');
        let mut parts = trimmed.splitn(3, '/');
        let backend_prefix = parts.next().unwrap_or("");
        if backend_prefix.is_empty() {
            anyhow::bail!(
                "listing prefix must name a backend, e.g. `az/container/dir`; got {prefix:?}"
            );
        }
        let backend: Backend = backend_prefix.parse().map_err(|_| {
            anyhow::anyhow!("unknown backend {backend_prefix:?} in listing prefix {prefix:?}")
        })?;
        let bucket = parts.next().unwrap_or("");
        if bucket.is_empty() {
            anyhow::bail!(
                "listing prefix must name a bucket/container, e.g. `az/container`; got {prefix:?}"
            );
        }
        self.ensure_configured_bucket(backend, bucket)?;
        let key_prefix = parts.next().unwrap_or("");

        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for page_number in 1..=MAX_LIST_PAGES {
            let page = origin_result(
                self.backend()?
                    .list_objects(bucket, key_prefix, cursor.as_deref(), LIST_PAGE_SIZE),
                |error| anyhow::anyhow!("list {prefix}: {error}"),
            )
            .await?;

            let page_len = page.objects.len();
            let remaining = MAX_LIST_OBJECTS.saturating_sub(out.len());
            if page_len > remaining || (page_len == remaining && page.next.is_some()) {
                anyhow::bail!(
                    "listing {prefix:?} exceeds the 10,000-object control-response \
                     limit; narrow the namespace prefix"
                );
            }
            for object in page.objects {
                out.push((
                    format!("{}/{}/{}", backend.prefix(), bucket, object.key),
                    object.size,
                ));
            }

            ensure_listing_fits_control_frame(prefix, &out)?;

            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(out),
            }
            if page_number == MAX_LIST_PAGES {
                anyhow::bail!(
                    "listing {prefix:?} did not complete within {MAX_LIST_PAGES} backend pages; \
                     narrow the namespace prefix"
                );
            }
        }

        unreachable!("the bounded listing loop always returns or reports its limit")
    }

    /// Return an object's size and current version (#318).
    ///
    /// Backs the `StatObject` control message. A client needs the version
    /// before it can address any block, since blocks are keyed by it, so this
    /// is a prerequisite for reading rather than a convenience.
    ///
    /// The result is not cached beyond the version cache the read path already
    /// maintains: a size can change under an overwrite, and serving a stale one
    /// would make a client read past the end of the new object.
    pub async fn stat_object(&self, object: &ObjectId) -> anyhow::Result<talon_core::ObjectStat> {
        self.ensure_configured_object(object)?;
        let stat = origin_result(self.backend()?.head(object), |error| {
            anyhow::anyhow!("stat object (HEAD): {error}")
        })
        .await?;
        if stat.version.0.trim().is_empty() {
            anyhow::bail!(
                "backend returned no version/etag for {object}; a client cannot address blocks \
                 without one"
            );
        }
        // Reuse the read path's cache so a stat immediately followed by a read
        // does not pay a second HEAD.
        self.store_version(object, &stat.version, stat.len);
        Ok(stat)
    }

    /// Resolve the object's current version, refusing an empty/missing version
    /// rather than caching under a placeholder (#119).
    ///
    /// Returns a fresh cached value when one is within the TTL and `force` is
    /// false; otherwise issues a backend `head()`, caches the result, and
    /// returns it. `force` bypasses the cache (used after a precondition
    /// failure) so the retry always sees the newest version (#163).
    pub(in crate::runtime) async fn resolve_object_stat(
        &self,
        object: &ObjectId,
        force: bool,
    ) -> anyhow::Result<ObjectStat> {
        talon_telemetry::observe("talon.version.resolve", "internal", async {
            if !force {
                if let Some(stat) = self.cached_object_stat(object) {
                    talon_telemetry::text("talon.version.source", "cache");
                    return Ok(stat);
                }
            }
            talon_telemetry::text(
                "talon.version.source",
                if force { "forced_head" } else { "head" },
            );
            let stat = origin_result(self.backend()?.head(object), |error| {
                anyhow::anyhow!("resolve object version (HEAD): {error}")
            })
            .await?;
            if stat.version.0.trim().is_empty() {
                anyhow::bail!(
                "backend returned no version/etag for {object}; refusing to cache without a version"
            );
            }
            self.store_version(object, &stat.version, stat.len);
            Ok(stat)
        })
        .await
    }

    /// Return a cached version for `object` if one is within the TTL.
    pub(in crate::runtime) fn cached_version(&self, object: &ObjectId) -> Option<Version> {
        self.cached_object_stat(object).map(|stat| stat.version)
    }

    // Read version and length under one lock: a concurrent version refresh must
    // not change store selection for an already-resolved request.
    fn cached_object_stat(&self, object: &ObjectId) -> Option<ObjectStat> {
        let cache = self.version_cache.lock().unwrap();
        let entry = cache.get(object)?;
        if entry.resolved_at.elapsed() < self.version_ttl {
            Some(ObjectStat {
                version: entry.version.clone(),
                len: entry.object_len,
            })
        } else {
            None
        }
    }

    /// Total object length recorded alongside a cached version, if any.
    ///
    /// The paged path uses this to size the last (short) block of an object, so
    /// it never charges capacity for — or tries to read — pages past EOF.
    pub(in crate::runtime) fn cached_object_len(
        &self,
        object: &ObjectId,
        version: &Version,
    ) -> Option<u64> {
        let cache = self.version_cache.lock().unwrap();
        let entry = cache.get(object)?;
        (entry.version == *version).then_some(entry.object_len)
    }

    /// Record a freshly-resolved version for `object`.
    pub(in crate::runtime) fn store_version(
        &self,
        object: &ObjectId,
        version: &Version,
        object_len: u64,
    ) {
        self.version_cache.lock().unwrap().insert(
            object.clone(),
            CachedVersion {
                version: version.clone(),
                object_len,
                resolved_at: Instant::now(),
            },
        );
    }

    /// Drop any cached version for `object` (after a precondition failure).
    pub(super) fn invalidate_version(&self, object: &ObjectId) {
        self.version_cache.lock().unwrap().remove(object);
    }
    /// Write a whole object through to the backend, then cache it (#226/#229).
    ///
    /// Uploads `body` to the origin (`backend.put`) and, on success, commits the
    /// bytes to the local cache under the version the store assigned, so an
    /// immediate read-after-write is a cache hit. If the backend PUT fails,
    /// nothing is cached and the error propagates — a failed write is never
    /// silently cached.
    ///
    /// v1 handles single-block objects (`body.len() <= block_size`); a larger
    /// object is rejected with a clear error (multi-block write is future work).
    /// Returns the committed version.
    pub async fn write_object(
        &self,
        object: &ObjectId,
        body: bytes::Bytes,
    ) -> anyhow::Result<Version> {
        self.ensure_configured_object(object)?;
        if body.len() as u64 > self.block_size as u64 {
            anyhow::bail!(
                "object {} is {} bytes; v1 write supports at most one block ({} bytes)",
                object.to_path(),
                body.len(),
                self.block_size
            );
        }
        // Write through to the origin first; the backend PUT is the durability
        // point. Only cache after it succeeds.
        let version = match self.backend()?.put(object, body.clone()).await {
            Ok(v) => {
                self.metrics.record_backend_write_success(body.len() as u64);
                v
            }
            Err(error) => {
                self.metrics.record_backend_write_error();
                return Err(error.into());
            }
        };
        // Refresh the version cache so a subsequent read resolves the new version
        // without a HEAD, and addresses the just-written block correctly (#163).
        self.store_version(object, &version, body.len() as u64);
        // Commit the written bytes to the local cache under the new version, so
        // read-after-write is a hit. Mirrors the miss-commit path.
        let block = self.block_for(object, 0, &version);
        let len = body.len() as u64;
        self.commit_cached_block(&block, body.clone()).await?;
        self.admit_l1_pages(&block, 0, body);
        tracing::info!(target: "talon_worker::runtime", object = %object.to_path(), bytes = len, version = %version, "wrote object");
        Ok(version)
    }

    /// Write a staged file through to the backend with bounded memory.
    ///
    /// Small files retain the existing cache-populating path. Larger files are
    /// streamed to the origin and intentionally left out of the single-block
    /// cache; subsequent reads resolve the new version and load ranges normally.
    pub async fn write_object_file(
        &self,
        object: &ObjectId,
        path: &Path,
        len: u64,
    ) -> anyhow::Result<Version> {
        self.ensure_configured_object(object)?;
        if len <= self.block_size as u64 {
            let body = tokio::fs::read(path).await?;
            if body.len() as u64 != len {
                anyhow::bail!(
                    "staged object {} changed size: expected {len}, found {}",
                    object.to_path(),
                    body.len()
                );
            }
            return self.write_object(object, bytes::Bytes::from(body)).await;
        }
        let old_version = self.cached_version(object);
        let version = match self.backend()?.put_file(object, path, len).await {
            Ok(version) => {
                self.metrics.record_backend_write_success(len);
                version
            }
            Err(error) => {
                self.metrics.record_backend_write_error();
                return Err(error.into());
            }
        };
        if let Some(old_version) = old_version {
            let old_block = self.block_for(object, 0, &old_version);
            if !self.small.as_ref().is_some_and(|s| s.contains(&old_block)) {
                self.unlink_units(self.lru.block_candidates(&old_block), 2)
                    .await;
            }
        }
        self.store_version(object, &version, len);
        tracing::info!(
            target: "talon_worker::runtime", object = %object.to_path(),
            bytes = len,
            version = %version,
            "streamed object"
        );
        Ok(version)
    }

    /// Maximum PUT body retained in memory and cached as one block.
    pub fn max_inline_write_bytes(&self) -> u64 {
        self.block_size as u64
    }

    /// Delete an object from the backend and evict it locally (#226/#229).
    ///
    /// Deletes at the origin (`backend.delete`, idempotent), then invalidates the
    /// cached version so a subsequent read re-resolves (and sees the object gone).
    /// Best-effort evicts the object's currently-cached block.
    pub async fn delete_object(&self, object: &ObjectId) -> anyhow::Result<()> {
        self.ensure_configured_object(object)?;
        match self.backend()?.delete(object).await {
            Ok(()) => self.metrics.record_backend_delete_success(),
            Err(error) => {
                self.metrics.record_backend_delete_error();
                return Err(error.into());
            }
        }
        // Evict the locally-cached block for the last-known version, if any, and
        // drop the cached version so the next read re-resolves.
        if let Some(version) = self.cached_version(object) {
            let block = self.block_for(object, 0, &version);
            self.unlink_units(self.lru.block_candidates(&block), 2)
                .await;
        }
        self.invalidate_version(object);
        tracing::info!(target: "talon_worker::runtime", object = %object.to_path(), "deleted object");
        Ok(())
    }

    /// The logical byte length of `block` — `block_size`, except for an object's
    /// last block, which is short.
    ///
    /// Use the block index first, then the cached object length for this version.
    /// Fetch fresh metadata only when both are absent.
    pub(super) async fn block_len(
        &self,
        object: &ObjectId,
        block: &BlockId,
    ) -> anyhow::Result<u64> {
        let block_size = self.block_size as u64;
        if let Some(meta) = self.index.summary(block) {
            return Ok(meta.len);
        }
        let object_len = match self.cached_object_len(object, &block.version) {
            Some(len) => len,
            None => {
                let stat = origin_result(self.backend()?.head(object), |error| {
                    anyhow::anyhow!("resolve object length (HEAD): {error}")
                })
                .await?;
                if block.version.as_str() != UNCHECKED_VERSION && stat.version != block.version {
                    return Err(Error::VersionMismatch {
                        expected: block.version.0.clone(),
                        found: stat.version.0,
                    }
                    .into());
                }
                self.store_version(object, &stat.version, stat.len);
                stat.len
            }
        };
        Ok(object_len.saturating_sub(block.offset).min(block_size))
    }
}
