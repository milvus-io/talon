use super::*;
use crate::background::BackgroundBudget;
use tokio::io::AsyncWriteExt;

const LOG_MAGIC: &[u8; 8] = b"TLNPAL03";
pub(crate) const FRAME_HEADER: usize = 12;
const COMPACT_BYTES: u64 = 1 << 20;

#[derive(Clone, Copy)]
pub(crate) struct JournalState {
    pub generation: u64,
    pub snapshot_bytes: u64,
    pub log_bytes: u64,
    pub full: bool,
}

impl Default for JournalState {
    fn default() -> Self {
        Self {
            generation: 0,
            snapshot_bytes: 0,
            log_bytes: 0,
            full: true,
        }
    }
}

impl JournalState {
    pub fn compact(self) -> bool {
        self.generation == 0
            || self.full
            || self.log_bytes >= COMPACT_BYTES.max(self.snapshot_bytes.div_ceil(2))
    }
}

pub(super) fn replay(
    dir: &Path,
    generation: u64,
    shard: usize,
    page_size: u32,
    records: &mut HashMap<Address, Ages>,
) -> anyhow::Result<u64> {
    let mut log = Vec::new();
    match File::open(dir.join(LOG_NAME)) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        file => file?
            .take((HEADER + 2 * MAX_BYTES + 1) as u64)
            .read_to_end(&mut log)?,
    };
    replay_bytes(&log, generation, shard, page_size, records)
}

pub(super) fn replay_bytes(
    log: &[u8],
    generation: u64,
    shard: usize,
    page_size: u32,
    records: &mut HashMap<Address, Ages>,
) -> anyhow::Result<u64> {
    if log.starts_with(b"TLNPAL01") || log.starts_with(b"TLNPAL02") {
        return Ok(0);
    }
    if log.starts_with(LOG_MAGIC)
        && log
            .get(8..16)
            .is_some_and(|raw| raw != generation.to_le_bytes())
    {
        return Ok(0);
    }
    read_header(log, LOG_MAGIC, page_size)?;
    anyhow::ensure!(log.len() <= HEADER + 2 * MAX_BYTES, "oversized access log");
    let mut input = &log[HEADER..];
    while let Some((frame, rest)) = input.split_at_checked(FRAME_HEADER) {
        let len = u32::from_le_bytes(frame[..4].try_into()?) as usize;
        anyhow::ensure!(
            (RECORD_HEADER..=MAX_BYTES).contains(&len),
            "invalid access frame length"
        );
        // An incomplete EOF frame may have been torn mid-append.
        let Some((body, rest)) = rest.split_at_checked(len) else {
            break;
        };
        anyhow::ensure!(
            xxh3_64(body) == u64::from_le_bytes(frame[4..].try_into()?),
            "access frame checksum mismatch"
        );
        apply_records(body, shard, false, records)?;
        input = rest;
    }
    Ok((log.len() - input.len()) as u64)
}

fn next_generation(path: &Path, previous: u64) -> anyhow::Result<u64> {
    let old_log = match File::open(path) {
        Ok(mut file) => {
            let mut header = [0; 16];
            match file.read_exact(&mut header) {
                Ok(_) if header.starts_with(LOG_MAGIC) => {
                    u64::from_le_bytes(header[8..].try_into()?)
                }
                Ok(_) => 0,
                Err(error) if error.kind() == ErrorKind::UnexpectedEof => 0,
                Err(error) => return Err(error.into()),
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => 0,
        Err(error) => return Err(error.into()),
    };
    // A failed publication may already have replaced the log on disk.
    let next = previous.checked_add(1).unwrap_or(1);
    Ok(if next == old_log {
        next.checked_add(1).unwrap_or(1)
    } else {
        next
    })
}

/// Encode a complete shard payload and checksum on the preparation thread.
pub(crate) fn prepare<'a>(
    dir: &Path,
    page_size: u32,
    state: JournalState,
    full: bool,
    records: impl Iterator<Item = (Address, &'a [(u32, u64)], bool)>,
) -> anyhow::Result<Vec<u8>> {
    if full {
        let generation = next_generation(&dir.join(LOG_NAME), state.generation)?;
        let mut bytes = header(MAGIC, generation, page_size).to_vec();
        encode(&mut bytes, records)?;
        bytes.extend_from_slice(&xxh3_64(&bytes).to_le_bytes());
        return Ok(bytes);
    }
    let mut bytes = vec![0; FRAME_HEADER];
    encode(&mut bytes, records)?;
    let body = &bytes[FRAME_HEADER..];
    if body.is_empty() {
        bytes.clear();
    } else {
        let len = body.len() as u32;
        let checksum = xxh3_64(body);
        bytes[..4].copy_from_slice(&len.to_le_bytes());
        bytes[4..FRAME_HEADER].copy_from_slice(&checksum.to_le_bytes());
    }
    Ok(bytes)
}

/// The caller owns the shard gate through prepare, flush and commit.
pub(crate) async fn flush(
    dir: &Path,
    page_size: u32,
    mut state: JournalState,
    full: bool,
    bytes: Vec<u8>,
    budget: Option<&BackgroundBudget>,
) -> anyhow::Result<(JournalState, usize)> {
    let log = dir.join(LOG_NAME);
    let written = if full {
        state.generation = read_header(&bytes, MAGIC, page_size)?;
        state.snapshot_bytes = bytes.len() as u64;
        publish(dir, FILE_NAME, &bytes, budget).await?;
        publish(
            dir,
            LOG_NAME,
            &header(LOG_MAGIC, state.generation, page_size),
            budget,
        )
        .await?;
        state.log_bytes = HEADER as u64;
        bytes.len() + HEADER
    } else if bytes.is_empty() {
        0
    } else {
        let mut file = tokio::fs::OpenOptions::new().append(true).open(log).await?;
        anyhow::ensure!(
            file.metadata().await?.len() == state.log_bytes,
            "access log length changed"
        );
        write_synced(&mut file, &bytes, budget, "file_sync").await?;
        state.log_bytes += bytes.len() as u64;
        bytes.len()
    };
    state.full = false;
    Ok((state, written))
}

async fn publish(
    dir: &Path,
    name: &str,
    bytes: &[u8],
    budget: Option<&BackgroundBudget>,
) -> anyhow::Result<()> {
    // Never recreate a missing shard directory.
    let directory = dir.to_owned();
    let (file, temp) = tokio::task::spawn_blocking(move || {
        tempfile::Builder::new()
            .prefix(TEMP_PREFIX)
            .tempfile_in(directory)
            .map(|temp| temp.into_parts())
    })
    .await??;
    let mut file = tokio::fs::File::from_std(file);
    let is_snapshot = name == FILE_NAME;
    write_synced(
        &mut file,
        bytes,
        budget,
        if is_snapshot {
            "file_sync"
        } else {
            "log_file_sync"
        },
    )
    .await?;
    #[cfg(test)]
    crate::page_access_store::checkpoint_fault(if is_snapshot { "rename" } else { "log_rename" })?;
    let target = dir.join(name);
    tokio::task::spawn_blocking(move || temp.persist(target)).await??;
    #[cfg(test)]
    crate::page_access_store::checkpoint_fault(if is_snapshot {
        "directory_sync"
    } else {
        "log_directory_sync"
    })?;
    tokio::fs::File::open(dir).await?.sync_all().await?;
    Ok(())
}

async fn write_synced(
    file: &mut tokio::fs::File,
    bytes: &[u8],
    budget: Option<&BackgroundBudget>,
    _fault: &'static str,
) -> anyhow::Result<()> {
    for chunk in bytes.chunks(64 << 10) {
        if let Some(budget) = budget {
            budget.bytes(chunk.len()).await;
        }
        file.write_all(chunk).await?;
    }
    #[cfg(test)]
    crate::page_access_store::checkpoint_fault(_fault)?;
    file.flush().await?;
    file.sync_all().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHARD: usize = 7;
    const PAGE_SIZE: u32 = 16;

    fn address(sequence: u64) -> Address {
        Address::Catalog(DiskId::from_raw((SHARD as u64) << 56 | sequence).unwrap())
    }

    async fn write(
        dir: &Path,
        state: JournalState,
        full: bool,
        pages: &[(u32, u64)],
    ) -> JournalState {
        let records = prepare(
            dir,
            PAGE_SIZE,
            state,
            full,
            [(address(1), pages, full)].into_iter(),
        )
        .unwrap();
        flush(dir, PAGE_SIZE, state, full, records, None)
            .await
            .unwrap()
            .0
    }

    fn recover(dir: &Path) -> ShardRecovery {
        load(dir, SHARD, PAGE_SIZE, 200).unwrap()
    }

    #[tokio::test]
    async fn complete_shard_deltas_replay_and_torn_tails_keep_only_complete_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let state = write(
            path,
            JournalState::default(),
            true,
            &[(0, 100), (1, 100), (2, 90)],
        )
        .await;
        let state = write(path, state, false, &[(0, 110)]).await;
        let prefix = std::fs::read(path.join(LOG_NAME)).unwrap();
        write(path, state, false, &[(1, 120), (2, 300)]).await;
        let log = std::fs::read(path.join(LOG_NAME)).unwrap();
        for end in prefix.len() + 1..log.len() {
            std::fs::write(path.join(LOG_NAME), &log[..end]).unwrap();
            let recovered = recover(path);
            assert!(!recovered.corrupt, "torn at {end}");
            assert_eq!(
                recovered.records[&address(1)].records,
                [(0, 110), (1, 100), (2, 90)].into()
            );
            assert!(recovered.journal.full);
            assert_eq!(recovered.journal.log_bytes, prefix.len() as u64);
        }
        std::fs::write(path.join(LOG_NAME), &log).unwrap();
        let recovered = recover(path);
        let record = &recovered.records[&address(1)];
        assert_eq!(record.records, [(0, 110), (1, 120)].into());
        assert_eq!(record.future, 1);
        let mut bad = log;
        *bad.last_mut().unwrap() ^= 1;
        std::fs::write(path.join(LOG_NAME), bad).unwrap();
        assert!(recover(path).corrupt);
        assert!(recover(path).records.is_empty());
    }

    #[tokio::test]
    async fn snapshot_and_log_publication_recover_at_each_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        for (stage, expected) in [
            ("file_sync", 110),
            ("rename", 110),
            ("directory_sync", 150),
            ("log_file_sync", 150),
            ("log_rename", 150),
            ("log_directory_sync", 150),
        ] {
            let state = write(path, JournalState::default(), true, &[(0, 100)]).await;
            let state = write(path, state, false, &[(0, 110)]).await;
            let records = prepare(
                path,
                PAGE_SIZE,
                state,
                true,
                [(address(1), &[(0, 150)][..], true)].into_iter(),
            )
            .unwrap();
            crate::page_access_store::FAIL_CHECKPOINT.with(|fault| fault.set(Some(stage)));
            let result = flush(path, PAGE_SIZE, state, true, records, None).await;
            crate::page_access_store::FAIL_CHECKPOINT.with(|fault| fault.set(None));
            assert!(result.is_err());
            let recovered = recover(path);
            assert!(!recovered.corrupt);
            assert_eq!(recovered.records[&address(1)].records[&0], expected);
            assert_eq!(std::fs::read_dir(path).unwrap().count(), 2);
            let repaired = write(path, state, true, &[(0, 160)]).await;
            assert_eq!(recover(path).records[&address(1)].records[&0], 160);
            assert_eq!(repaired.log_bytes, HEADER as u64);
        }
        assert!(load(path, SHARD + 1, PAGE_SIZE, 200).unwrap().corrupt);
        assert!(load(path, SHARD, PAGE_SIZE * 2, 200).unwrap().corrupt);
    }

    #[tokio::test]
    async fn tombstone_and_refill_are_scoped_to_their_disk_ids() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let state = write(path, JournalState::default(), true, &[(0, 100)]).await;
        let records = prepare(
            path,
            PAGE_SIZE,
            state,
            false,
            [
                (address(1), &[][..], true),
                (address(2), &[(0, 150)][..], true),
            ]
            .into_iter(),
        )
        .unwrap();
        flush(path, PAGE_SIZE, state, false, records, None)
            .await
            .unwrap();
        let recovered = recover(path);
        assert!(!recovered.records.contains_key(&address(1)));
        assert_eq!(recovered.records[&address(2)].records[&0], 150);
        // Both address kinds have a fixed nine-byte encoding.
        assert_ne!(address(2), Address::Standalone(address(2).raw()));
    }

    #[test]
    fn snapshot_decoder_rejects_duplicate_addresses_and_unsorted_pages() {
        let mut records = HashMap::new();
        let mut encoded = Vec::new();
        encode(
            &mut encoded,
            [(address(1), &[][..], true), (address(1), &[][..], true)].into_iter(),
        )
        .unwrap();
        assert!(apply_records(&encoded, SHARD, true, &mut records).is_err());
        encoded.clear();
        encode(
            &mut encoded,
            [(address(2), &[(1, 100), (0, 100)][..], true)].into_iter(),
        )
        .unwrap();
        assert!(apply_records(&encoded, SHARD, true, &mut records).is_err());
    }
}
