use super::*;
use crate::small_store::catalog::Address;
use std::io::{BufReader, Read};

const ROWS_PER_BATCH: usize = 512;
const SNAPSHOT_MAGIC: &[u8; 8] = b"TLSA0003";
const DELTA_MAGIC: &[u8; 8] = b"TLSL0002";
const ENTRY_BYTES: usize = 12;
const GROUP_HEADER_BYTES: usize = 12;
const FRAME_HEADER_BYTES: usize = 12;
const PERIODIC_DELTA_BATCHES: usize = 4;

impl SmallObjectStore {
    #[cfg(test)]
    pub(crate) fn compact_access_age(&self, key: &talon_core::BlockId) -> u64 {
        let catalog = self.journal.model.0.read().unwrap();
        let slot = catalog
            .find(&key.view(), super::super::lookup::VISIBLE)
            .unwrap();
        let (recency, time) = catalog.recency_at(slot).unwrap();
        recency.time(time.load(Ordering::Relaxed))
    }

    pub(crate) fn init_recency(&self) {
        let mut catalog = self.journal.model.0.write().unwrap();
        catalog.recency = Some(crate::small_store::recency::Recency::new(&catalog.model));
    }

    pub(crate) fn has_recency(&self) -> bool {
        self.journal.model.0.read().unwrap().recency.is_some()
    }

    pub(crate) fn recency_for_unlink(&self, nonblocking: bool) -> Option<bool> {
        let catalog = crate::small_store::read_for_unlink(&self.journal.model.0, nonblocking)?;
        Some(catalog.recency.is_some())
    }

    pub(crate) fn idle_recency_candidates(
        &self,
        cursor: &mut IdleRecencyCursor,
        now: u64,
        age: u64,
        scan: usize,
        deletes: usize,
    ) -> Vec<(CacheUnit, Arc<crate::small_store::policy::SmallAccess>)> {
        let catalog = self.journal.model.0.read().unwrap();
        let Some(end) = cursor.end.or_else(|| {
            let (&id, segment) = catalog.model.segments.last_key_value()?;
            Some((id, segment.bytes))
        }) else {
            return Vec::new();
        };
        // Freeze the active segment's extent as well as its ID. Otherwise a
        // busy stream can keep the sweep from returning to older rows.
        cursor.end = Some(end);
        let mut candidates = Vec::new();
        let done = catalog.visit_recency(&mut cursor.next, end, scan, |slot, id, row| {
            let (recency, value) = catalog.recency_at(slot).unwrap();
            if now.saturating_sub(recency.time(value.load(Ordering::Relaxed))) > age {
                let records = &catalog.segment(id).unwrap().records;
                let (offset, record) = records
                    .metadata(row)
                    .map(|record| (record.offset, record))
                    .unwrap();
                let ticket = catalog.compact_access(slot, (id, offset), record.stored_len());
                let ticket = ticket.small().unwrap();
                if ticket.state.lock().unwrap().pins == 0 {
                    let (_, record) = records.get(row).unwrap();
                    candidates.push((record.key.view().cache_unit(), ticket.clone()));
                }
            }
            candidates.len() < deletes
        });
        if done {
            *cursor = IdleRecencyCursor::default();
        }
        candidates
    }

    pub(super) fn restore_compact_access(&self) {
        self.restore_compact_access_with_log(open_access);
    }

    pub(super) fn restore_compact_access_with_log<R: Read>(
        &self,
        open_log: impl FnOnce(&std::path::Path) -> io::Result<Option<R>>,
    ) {
        let started = Instant::now();
        let persistence = &self.journal.access;
        let root = &persistence.root;
        let catalog = self.journal.model.0.read().unwrap();
        let recency = catalog.recency.as_ref().unwrap();
        let result = (|| -> io::Result<(DiskState, usize)> {
            let Some(mut snapshot) = open_access(&root.join(FILE))? else {
                return Ok((DiskState::default(), 0));
            };
            let mut state = DiskState {
                generation: read_header(&mut snapshot, SNAPSHOT_MAGIC)?.ok_or_else(|| {
                    invalid("unsupported or truncated compact access snapshot header")
                })?,
                snapshot_bytes: snapshot.get_ref().metadata()?.len(),
                ..Default::default()
            };

            let mut matched = 0;
            let mut repaired = false;
            let mut apply = |id, entries: &[u8]| {
                let Some(segment) = catalog.model.segments.get(&id) else {
                    return;
                };
                let records = &segment.records;
                let times = recency.segment_times(id);
                let mut row = 0;
                for (offset, time) in decode_entries(entries) {
                    let offset = u64::from(offset);
                    if offset >= segment.durable_end {
                        break;
                    }
                    row = records.position_from(row, offset);
                    if records.offset_matches(row, offset) {
                        matched += usize::from(recency.restore(&times[row], time));
                        repaired |= time == 0 || time > recency.started;
                        row += 1;
                    }
                }
            };
            replay_access(&mut snapshot, false, &mut apply)?;
            if let Some(mut log) = open_log(&root.join(LOG))? {
                match read_header(&mut log, DELTA_MAGIC)? {
                    Some(generation) if generation == state.generation => {
                        let mut end = HEADER;
                        let damaged = replay_access(&mut log, true, |id, body| {
                            apply(id, body);
                            end += (FRAME_HEADER_BYTES + GROUP_HEADER_BYTES + body.len()) as u64;
                        })?;
                        // Keep validated ages. A full cut replaces the damaged
                        // log, whose unread suffix might still contain frames.
                        state.log_bytes = (!damaged).then_some(end);
                        state.full = damaged;
                    }
                    Some(_) => {} // A different generation cannot replay.
                    None => {
                        state.log_bytes = None;
                        state.full = true;
                    }
                }
            }
            state.full |= repaired || matched < catalog.live.values().sum();
            Ok((state, matched))
        })();
        match result {
            Ok((state, matched)) => {
                *persistence.disk.lock().unwrap() = state;
                tracing::info!(root = %self.root.display(), matched,
                    access_ms = started.elapsed().as_secs_f64() * 1000.0,
                    snapshot_bytes = state.snapshot_bytes, log_bytes = ?state.log_bytes,
                    "small compact access restored");
            }
            Err(error) => {
                // Startup publishes no readers until the replay is complete.
                recency.reset();
                *persistence.disk.lock().unwrap() = DiskState::default();
                tracing::warn!(%error, root = %self.root.display(), "small object access recovery failed; starting fresh idle windows");
            }
        }
        match allocated(root) {
            Ok(size) => persistence.bytes.store(size, Ordering::Relaxed),
            Err(error) => {
                persistence.allocation_dirty.store(true, Ordering::Relaxed);
                tracing::warn!(%error, root = %root.display(), "refreshing small access allocation failed")
            }
        }
    }

    pub(super) async fn checkpoint_compact_access(
        &self,
        budget: Option<&crate::background::BackgroundBudget>,
        flush: Flush<'_>,
    ) -> io::Result<()> {
        let persistence = &self.journal.access;
        let state = *persistence.disk.lock().unwrap();
        let full = state.full
            || state.log_bytes.unwrap_or(0)
                >= MIN_COMPACT_BYTES.max(state.snapshot_bytes.div_ceil(2));
        let _relocation = if full && flush.allows_full() {
            Some(flush.wait(persistence.relocation.write()).await?)
        } else {
            None
        };
        // A stopped or failed flush may already have sampled dirty rows.
        // Retry from all live ages, keeping the durable log end for relocation.
        persistence.disk.lock().unwrap().full = true;
        if full && !flush.allows_full() {
            return Ok(());
        }
        let mut scan = AccessScan {
            cursor: (0, 0),
            ceiling: self
                .journal
                .model
                .0
                .read()
                .unwrap()
                .model
                .segments
                .last_key_value()
                .map_or((0, 0), |(&id, segment)| (id, segment.bytes)),
            full,
        };
        let root = &persistence.root;
        if full {
            let mut state = *persistence.disk.lock().unwrap();
            let generation = state.generation;
            let log_path = root.join(LOG);
            let _io = flush.grant(budget, 0).await?;
            state.generation =
                tokio::task::spawn_blocking(move || next_generation(&log_path, generation))
                    .await
                    .map_err(io::Error::other)??;
            drop(_io);
            persistence.allocation_dirty.store(true, Ordering::Relaxed);
            let tmp = root.join(SNAPSHOT_TEMP);
            let fd = {
                let _io = flush.grant(budget, HEADER as usize).await?;
                let fd = disk_io::open(tmp.clone(), disk_io::Open::Replace).await?;
                disk_io::write(
                    fd.clone(),
                    header(SNAPSHOT_MAGIC, state.generation).into(),
                    0,
                )
                .await?;
                fd
            };
            #[cfg(test)]
            self.pause_access_flush().await;
            let mut offset = HEADER;
            loop {
                let (bytes, done) = scan.next_batch(&self.journal.model, flush).await?;
                if !bytes.is_empty() {
                    let _io = flush.grant(budget, bytes.len()).await?;
                    let len = bytes.len() as u64;
                    disk_io::write(fd.clone(), bytes.into(), offset).await?;
                    offset += len;
                }
                if done {
                    break;
                }
            }
            let mut footer = Vec::new();
            format::frame(&mut footer, &[])?;
            let _io = flush.grant(budget, footer.len()).await?;
            let len = footer.len() as u64;
            disk_io::write(fd.clone(), footer.into(), offset).await?;
            offset += len;
            disk_io::sync(fd).await?;
            drop(_io);
            // Once rename starts, finish both directory updates with this grant.
            let _io = flush.grant(budget, HEADER as usize).await?;
            disk_io::rename(tmp, root.join(FILE)).await?;
            state.snapshot_bytes = offset;
            state.log_bytes = Some(0);
            // A retry syncs this rename before replacing the preceding log.
            *persistence.disk.lock().unwrap() = DiskState {
                full: true,
                ..state
            };
            create_log(root, state.generation).await?;
            state.log_bytes = Some(HEADER);
            state.full = false;
            *persistence.disk.lock().unwrap() = state;
            return Ok(());
        }

        #[cfg(test)]
        self.pause_access_flush().await;
        self.append_access_delta(scan, budget, flush).await
    }

    async fn append_access_delta(
        &self,
        mut scan: AccessScan,
        budget: Option<&crate::background::BackgroundBudget>,
        flush: Flush<'_>,
    ) -> io::Result<()> {
        let persistence = &self.journal.access;
        // Amortize periodic syncs while keeping shutdown admissions short.
        let batch_limit = match flush {
            Flush::Periodic(_) => PERIODIC_DELTA_BATCHES,
            Flush::Shutdown { .. } => 1,
        };
        let mut group = Vec::with_capacity(batch_limit);
        let mut remaining = flush.byte_limit();
        let mut done = false;
        while !done {
            let mut group_bytes = 0;
            while group.len() < batch_limit && !done {
                let (bytes, finished) = scan.next_batch(&self.journal.model, flush).await?;
                done = finished;
                if !bytes.is_empty() {
                    group_bytes += bytes.len();
                    group.push(Bytes::from(bytes));
                }
            }
            if group.is_empty() {
                break;
            }
            if persistence.disk.lock().unwrap().log_bytes == Some(0) {
                group_bytes += HEADER as usize;
            }
            remaining = remaining
                .checked_sub(group_bytes as u64)
                .ok_or(io::ErrorKind::Interrupted)?;

            // A group admits I/O only after byte pacing, then uses the latest
            // synced append offset. Relocation can write between groups.
            let _io = flush.grant(budget, group_bytes).await?;
            let _log = flush.wait(persistence.log_write.lock()).await?;
            flush.check()?;
            append_log(persistence, async |file, mut offset| {
                for bytes in group.drain(..) {
                    let len = bytes.len() as u64;
                    disk_io::write(file.clone(), bytes, offset).await?;
                    offset += len;
                }
                #[cfg(test)]
                if self.journal.control.fail_delta_group.fetch_update(
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                    |left| left.checked_sub(1),
                ) == Ok(1)
                {
                    return Err(io::Error::other("injected access delta group sync failure"));
                }
                Ok(offset)
            })
            .await?;
            // Account for the synced growth before the next pacing wait.
            // A stat failure leaves accounting pending while ages stay durable.
            drop(_io);
            if let Err(error) = persistence.refresh_allocated(Ok(())).await {
                tracing::warn!(%error, root = %persistence.root.display(),
                    "refreshing small access allocation failed");
            }
        }
        flush.check()?;
        let mut state = persistence.disk.lock().unwrap();
        state.full = state.log_bytes.is_none();
        Ok(())
    }
}

struct AccessScan {
    cursor: Address,
    ceiling: Address,
    full: bool,
}

impl AccessScan {
    async fn next_batch(
        &mut self,
        model: &super::super::catalog::LiveModel,
        flush: Flush<'_>,
    ) -> io::Result<(Vec<u8>, bool)> {
        let mut batch = AgeBatch::default();
        loop {
            flush.check()?;
            let done = {
                let catalog = model.0.read().unwrap();
                let recency = catalog.recency.as_ref().unwrap();
                let mut sample = |id, row| {
                    let segment = catalog.segment(id).unwrap();
                    let offset = segment.records.offset_at(row);
                    // The journal applies events before acknowledging fsync.
                    if offset < recency.durable_end(id) {
                        if let Some(time) = recency.sample(id, row, self.full) {
                            batch.push(id, offset as u32, time);
                        }
                    }
                    true
                };
                if self.full {
                    catalog.visit_recency(
                        &mut self.cursor,
                        self.ceiling,
                        ROWS_PER_BATCH,
                        |_, id, row| sample(id, row),
                    )
                } else {
                    catalog.visit_dirty_recency(
                        &mut self.cursor,
                        self.ceiling,
                        ROWS_PER_BATCH,
                        sample,
                    )
                }
            };
            // Keep each on-disk frame bounded independently of the write size.
            batch.flush();
            if done || batch.bytes.len() >= WRITE_BYTES {
                return Ok((batch.bytes, done));
            }
            tokio::task::yield_now().await;
        }
    }
}

pub(super) fn relocation_bytes(rows: usize) -> usize {
    if rows == 0 {
        return 0;
    }
    rows * ENTRY_BYTES
        + rows.div_ceil(ROWS_PER_BATCH) * (GROUP_HEADER_BYTES + FRAME_HEADER_BYTES)
        + HEADER as usize
}

fn open_access(path: &std::path::Path) -> io::Result<Option<BufReader<std::fs::File>>> {
    match std::fs::File::open(path) {
        Ok(file) => Ok(Some(BufReader::with_capacity(1 << 20, file))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

async fn create_log(root: &std::path::Path, generation: u64) -> io::Result<Arc<OwnedFd>> {
    // Commit the snapshot's directory entry before replacing its predecessor's log.
    disk_io::sync_dir(root.to_owned()).await?;
    let temp = root.join(LOG_TEMP);
    let fd = disk_io::open(temp.clone(), disk_io::Open::Replace).await?;
    disk_io::write(fd.clone(), header(DELTA_MAGIC, generation).into(), 0).await?;
    disk_io::sync(fd.clone()).await?;
    disk_io::rename(temp, root.join(LOG)).await?;
    disk_io::sync_dir(root.to_owned()).await?;
    Ok(fd)
}

async fn append_log(
    persistence: &Persistence,
    write: impl AsyncFnOnce(&Arc<OwnedFd>, u64) -> io::Result<u64>,
) -> io::Result<()> {
    let state = *persistence.disk.lock().unwrap();
    let mut end = state
        .log_bytes
        .ok_or_else(|| invalid("compact access log needs a full rewrite"))?;
    persistence.allocation_dirty.store(true, Ordering::Relaxed);
    let file = if end == 0 {
        let file = create_log(&persistence.root, state.generation).await?;
        end = HEADER;
        persistence.disk.lock().unwrap().log_bytes = Some(end);
        file
    } else {
        disk_io::open(persistence.root.join(LOG), disk_io::Open::Update).await?
    };
    let result = async {
        let new_end = write(&file, end).await?;
        disk_io::sync(file.clone()).await?;
        Ok(new_end)
    }
    .await;
    match result {
        Ok(new_end) => persistence.disk.lock().unwrap().log_bytes = Some(new_end),
        Err(error) => {
            // This writer owns all changes beyond the previously synced end.
            // Replay never takes this path or truncates unverified disk data.
            let rollback = async {
                disk_io::truncate(file.clone(), end).await?;
                disk_io::sync(file).await
            }
            .await;
            if let Err(rollback_error) = rollback {
                let mut disk = persistence.disk.lock().unwrap();
                disk.log_bytes = None;
                disk.full = true;
                tracing::warn!(%rollback_error, "rolling back access append failed");
            }
            return Err(error);
        }
    }
    Ok(())
}

fn read_header(reader: &mut impl Read, magic: &[u8; 8]) -> io::Result<Option<u64>> {
    let mut header = [0; HEADER as usize];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    let generation = u64::from_le_bytes(header[8..].try_into().unwrap());
    Ok((&header[..8] == magic && generation != 0).then_some(generation))
}

fn next_generation(log: &std::path::Path, base: u64) -> io::Result<u64> {
    // Inspect the still-published log even when startup could not read it.
    // Only choose an ID that cannot revive that log after the snapshot rename.
    let log = match open_access(log)? {
        Some(mut file) => read_header(&mut file, DELTA_MAGIC)?.unwrap_or(0),
        None => 0,
    };
    let previous = if base == 0 { log } else { base };
    let next = previous.checked_add(1).unwrap_or(1);
    Ok(if next == log {
        next.checked_add(1).unwrap_or(1)
    } else {
        next
    })
}

#[derive(Default)]
struct AgeBatch {
    bytes: Vec<u8>,
    group: Vec<u8>,
    segment: u64,
}

impl AgeBatch {
    fn push(&mut self, segment: u64, offset: u32, time: u64) {
        if self.group.is_empty() || self.segment != segment {
            self.flush();
            self.segment = segment;
            self.group.extend_from_slice(&segment.to_le_bytes());
            self.group.extend_from_slice(&[0; 4]);
        }
        self.group.extend_from_slice(&offset.to_le_bytes());
        self.group.extend_from_slice(&time.to_le_bytes());
    }

    fn flush(&mut self) {
        if self.group.is_empty() {
            return;
        }
        let count = ((self.group.len() - GROUP_HEADER_BYTES) / ENTRY_BYTES) as u32;
        self.group[8..12].copy_from_slice(&count.to_le_bytes());
        format::frame(&mut self.bytes, &self.group).expect("write access frame to memory");
        self.group.clear();
    }
}

fn decode_entries(input: &[u8]) -> impl Iterator<Item = (u32, u64)> + '_ {
    input.chunks_exact(ENTRY_BYTES).map(|row| {
        (
            u32::from_le_bytes(row[..4].try_into().unwrap()),
            u64::from_le_bytes(row[4..].try_into().unwrap()),
        )
    })
}

fn replay_access(
    reader: &mut impl Read,
    log: bool,
    mut apply: impl FnMut(u64, &[u8]),
) -> io::Result<bool> {
    let mut header = [0; FRAME_HEADER_BYTES];
    let mut record = Vec::new();
    let mut previous = (0, 0);
    let damage = |message| {
        if log {
            Ok(true)
        } else {
            Err(invalid(message))
        }
    };
    let read_tail = |reader: &mut dyn Read, target: &mut [u8]| -> io::Result<bool> {
        match reader.read_exact(target) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
            Err(error) => Err(error),
        }
    };
    loop {
        match reader.read_exact(&mut header[..1]) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                return if log {
                    Ok(false)
                } else {
                    Err(invalid("missing compact access footer"))
                };
            }
            Err(error) => return Err(error),
        }
        if !read_tail(reader, &mut header[1..])? {
            return damage("truncated compact access frame header");
        }
        let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        if len == 0 && !log {
            let expected = u64::from_le_bytes(header[4..].try_into().unwrap());
            if expected != xxhash_rust::xxh3::xxh3_64(&[]) || reader.read(&mut [0])? != 0 {
                return Err(invalid("invalid compact access footer"));
            }
            return Ok(false);
        }
        if !(GROUP_HEADER_BYTES + ENTRY_BYTES..=GROUP_HEADER_BYTES + ROWS_PER_BATCH * ENTRY_BYTES)
            .contains(&len)
            || (len - GROUP_HEADER_BYTES) % ENTRY_BYTES != 0
        {
            return damage("compact access frame length");
        }
        record.resize(len, 0);
        if !read_tail(reader, &mut record)? {
            return damage("truncated compact access frame body");
        }
        let expected = u64::from_le_bytes(header[4..].try_into().unwrap());
        if xxhash_rust::xxh3::xxh3_64(&record) != expected {
            return damage("compact access frame checksum");
        }
        let mut body = record.as_slice();
        let segment = format::u64(&mut body)?;
        let count = format::u32(&mut body)? as usize;
        if segment == 0 || count != body.len() / ENTRY_BYTES {
            return damage("compact access frame count or segment");
        }
        if log {
            previous = (0, 0);
        }
        for (offset, time) in decode_entries(body) {
            let address = (segment, offset);
            if offset >= 1 << 30 || time >= 1 << 62 || address <= previous {
                return damage("compact access row bounds or order");
            }
            previous = address;
        }
        apply(segment, body);
    }
}

// Called after syncing the destination data and directory, with the relocation
// gate and I/O permit held but outside the foreground publication locks. A
// failed Replace leaves the source visible. The destination stays invisible
// and its durable file or WAL record prevents allocator reuse after a crash.
pub(in crate::small_store) async fn persist_relocation(
    journal: &journal::Journal,
    old: u64,
    copy: &StagedSegment,
) -> io::Result<bool> {
    let persistence = &journal.access;
    let _writer = persistence.log_write.lock().await;
    if !persistence.has_base() {
        return Ok(false);
    }
    let result = append_log(persistence, async |fd, mut offset| {
        let mut translations: Vec<_> = copy
            .records
            .iter()
            .map(|(&old, record)| (old, record.new_offset))
            .collect();
        translations.sort_unstable();
        let mut batch = AgeBatch::default();
        for rows in translations.chunks(ROWS_PER_BATCH) {
            {
                let catalog = journal.model.0.read().unwrap();
                let recency = catalog.recency.as_ref().unwrap();
                let times = recency.segment_times(old);
                let records = &catalog.segment(old).unwrap().records;
                let mut row = 0;
                for &(offset, new_offset) in rows {
                    row = records.position_from(row, offset);
                    // Staged deletes are reconciled before Replace.
                    if records.offset_matches(row, offset) {
                        let time = recency.time(times[row].load(Ordering::Relaxed));
                        batch.push(copy.id, new_offset as u32, time);
                        row += 1;
                    }
                }
            }
            batch.flush();
            if batch.bytes.len() >= WRITE_BYTES {
                let bytes = std::mem::take(&mut batch.bytes);
                let len = bytes.len() as u64;
                disk_io::write(fd.clone(), bytes.into(), offset).await?;
                offset += len;
            }
        }
        if !batch.bytes.is_empty() {
            let len = batch.bytes.len() as u64;
            disk_io::write(fd.clone(), batch.bytes.into(), offset).await?;
            offset += len;
        }
        #[cfg(test)]
        if journal
            .control
            .fail_access_sync
            .swap(false, Ordering::Relaxed)
        {
            return Err(io::Error::other("injected access relocation sync failure"));
        }
        Ok(offset)
    })
    .await;
    persistence.refresh_allocated(result).await?;
    Ok(true)
}

#[cfg(test)]
pub(super) fn read_log(path: &std::path::Path) -> Vec<(u64, u32, u64)> {
    let mut log = open_access(&path.join(LOG)).unwrap().unwrap();
    read_header(&mut log, DELTA_MAGIC).unwrap().unwrap();
    let mut rows = Vec::new();
    assert!(!replay_access(&mut log, true, |segment, body| {
        rows.extend(decode_entries(body).map(|(offset, time)| (segment, offset, time)));
    })
    .unwrap());
    rows
}
