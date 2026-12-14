//! Advisory shard snapshots and append-only access deltas.
mod journal;

use crate::fs::storage_address::DiskId;
use crate::meta::block_key::BlockKey;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{ErrorKind, Read};
use std::path::Path;
use xxhash_rust::xxh3::xxh3_64;

pub(crate) use journal::{flush, prepare, JournalState, FRAME_HEADER};

const MAGIC: &[u8; 8] = b"TLNSHR04";
pub(crate) const LOG_NAME: &str = "access.log";
pub(crate) const FILE_NAME: &str = "access.shard";
pub(crate) const TEMP_PREFIX: &str = "access.shard.tmp.";
pub(crate) const MAX_BYTES: usize = 64 << 20;
const HEADER: usize = 20;
const CHECKSUM: usize = 8;
pub(crate) const RECORD_HEADER: usize = 14;
pub(crate) const PAGE_BYTES: usize = 12;

// DiskId identifies a durable catalog incarnation. Standalone stores use
// the same digest as their directory name, in a separate address space.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Address {
    Catalog(DiskId),
    Standalone(u64),
}

impl Address {
    pub fn of(disk: Option<DiskId>, key: &BlockKey) -> Self {
        disk.map_or_else(
            || {
                let mut hash = DefaultHasher::new();
                key.hash(&mut hash);
                Self::Standalone(hash.finish())
            },
            Self::Catalog,
        )
    }

    #[cfg(test)]
    pub fn standalone(id: &talon_core::BlockId) -> Self {
        Self::of(None, &BlockKey::new(id))
    }

    fn raw(self) -> u64 {
        match self {
            Self::Catalog(disk) => disk.raw(),
            Self::Standalone(raw) => raw,
        }
    }
}

#[derive(Debug)]
pub(crate) struct CheckpointTooLarge;

impl std::fmt::Display for CheckpointTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("access shard exceeds checkpoint body limit")
    }
}

impl std::error::Error for CheckpointTooLarge {}

type Ages = BTreeMap<u32, u64>;

#[derive(Default)]
pub(crate) struct ShardRecovery {
    pub records: HashMap<Address, crate::page_access_store::AccessRecovery>,
    pub corrupt: bool,
    pub journal: JournalState,
}

pub(crate) fn load(dir: &Path, shard: usize, page_size: u32, now: u64) -> Option<ShardRecovery> {
    let path = dir.join(FILE_NAME);
    let result = (|| -> anyhow::Result<_> {
        let mut file = match File::open(&path) {
            Err(error) if error.kind() == ErrorKind::NotFound => {
                // An orphan log has no baseline to qualify its records.
                return Ok(dir
                    .join(LOG_NAME)
                    .try_exists()?
                    .then(ShardRecovery::default));
            }
            file => file?,
        };
        let mut magic = [0; 8];
        file.read_exact(&mut magic)?;
        if &magic == b"TLNSHR01" || &magic == b"TLNSHR02" {
            return Ok(Some(ShardRecovery::default()));
        }
        let mut bytes = magic.to_vec();
        file.take((HEADER + MAX_BYTES + CHECKSUM + 1 - magic.len()) as u64)
            .read_to_end(&mut bytes)?;
        let (generation, mut records) = decode_snapshot_bytes(&bytes, shard, page_size)?;
        let log_bytes = journal::replay(dir, generation, shard, page_size, &mut records)?;
        let records = records
            .into_iter()
            .map(|(address, mut records)| {
                let before = records.len();
                records.retain(|_, age| *age <= now);
                let future = before - records.len();
                (
                    address,
                    crate::page_access_store::AccessRecovery {
                        records,
                        future,
                        ..Default::default()
                    },
                )
            })
            .collect();
        Ok(Some(ShardRecovery {
            records,
            corrupt: false,
            journal: JournalState {
                generation,
                snapshot_bytes: bytes.len() as u64,
                log_bytes,
                // Rebuild once per populated shard after startup. This prunes
                // retired ages and replaces a missing, stale or torn log.
                full: true,
            },
        }))
    })();
    match result {
        Ok(recovered) => recovered,
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "invalid paged access checkpoint; resetting ages");
            Some(ShardRecovery {
                corrupt: true,
                ..Default::default()
            })
        }
    }
}

fn header(magic: &[u8; 8], generation: u64, page_size: u32) -> [u8; HEADER] {
    let mut bytes = [0; HEADER];
    bytes[..8].copy_from_slice(magic);
    bytes[8..16].copy_from_slice(&generation.to_le_bytes());
    bytes[16..].copy_from_slice(&page_size.to_le_bytes());
    bytes
}

fn read_header(bytes: &[u8], magic: &[u8; 8], page_size: u32) -> anyhow::Result<u64> {
    anyhow::ensure!(
        bytes.len() >= HEADER && bytes.starts_with(magic),
        "invalid access checkpoint header"
    );
    let generation = u64::from_le_bytes(bytes[8..16].try_into()?);
    anyhow::ensure!(generation != 0, "invalid access generation");
    anyhow::ensure!(
        u32::from_le_bytes(bytes[16..20].try_into()?) == page_size,
        "access checkpoint page size mismatch"
    );
    Ok(generation)
}

fn encode<'a>(
    bytes: &mut Vec<u8>,
    records: impl Iterator<Item = (Address, &'a [(u32, u64)], bool)>,
) -> anyhow::Result<()> {
    let body_start = bytes.len();
    for (address, pages, replace) in records {
        anyhow::ensure!(
            bytes.len() - body_start + RECORD_HEADER + pages.len() * PAGE_BYTES <= MAX_BYTES,
            CheckpointTooLarge
        );
        bytes.push(u8::from(matches!(address, Address::Catalog(_))));
        bytes.extend_from_slice(&address.raw().to_le_bytes());
        bytes.push(u8::from(replace));
        bytes.extend_from_slice(&(pages.len() as u32).to_le_bytes());
        for &(page, age) in pages {
            bytes.extend_from_slice(&page.to_le_bytes());
            bytes.extend_from_slice(&age.to_le_bytes());
        }
    }
    Ok(())
}

fn apply_records(
    mut bytes: &[u8],
    shard: usize,
    full: bool,
    records: &mut HashMap<Address, Ages>,
) -> anyhow::Result<()> {
    while !bytes.is_empty() {
        let Some((header, rest)) = bytes.split_at_checked(RECORD_HEADER) else {
            anyhow::bail!("truncated access record");
        };
        let raw = u64::from_le_bytes(header[1..9].try_into()?);
        anyhow::ensure!(
            (raw >> 56) as usize == shard,
            "access record in wrong shard"
        );
        let address = match header[0] {
            0 => Address::Standalone(raw),
            1 => Address::Catalog(
                DiskId::from_raw(raw).ok_or_else(|| anyhow::anyhow!("invalid paged DiskId"))?,
            ),
            _ => anyhow::bail!("invalid access address"),
        };
        let replace = header[9] == 1;
        anyhow::ensure!(
            header[9] <= 1 && (!full || replace),
            "invalid access record operation"
        );
        let count = u32::from_le_bytes(header[10..].try_into()?) as usize;
        anyhow::ensure!(count <= rest.len() / PAGE_BYTES, "truncated access ages");
        let (pages, rest) = rest.split_at(count * PAGE_BYTES);
        bytes = rest;
        if full {
            anyhow::ensure!(!records.contains_key(&address), "duplicate access address");
        } else if replace && count == 0 {
            records.remove(&address);
            continue;
        }
        let ages = records.entry(address).or_default();
        if replace {
            ages.clear();
        }
        let mut last = None;
        for pair in pages.chunks_exact(PAGE_BYTES) {
            let page = u32::from_le_bytes(pair[..4].try_into()?);
            anyhow::ensure!(last.map_or(true, |old| old < page), "unsorted access pages");
            last = Some(page);
            ages.insert(page, u64::from_le_bytes(pair[4..].try_into()?));
        }
    }
    Ok(())
}

fn decode_snapshot_bytes(
    bytes: &[u8],
    shard: usize,
    page_size: u32,
) -> anyhow::Result<(u64, HashMap<Address, Ages>)> {
    anyhow::ensure!(
        (HEADER + CHECKSUM..=HEADER + MAX_BYTES + CHECKSUM).contains(&bytes.len()),
        "invalid access snapshot length"
    );
    let generation = read_header(bytes, MAGIC, page_size)?;
    let end = bytes.len() - CHECKSUM;
    anyhow::ensure!(
        xxh3_64(&bytes[..end]) == u64::from_le_bytes(bytes[end..].try_into()?),
        "access snapshot checksum mismatch"
    );
    let mut records = HashMap::new();
    apply_records(&bytes[HEADER..end], shard, true, &mut records)?;
    Ok((generation, records))
}

/// Exercise advisory page-access snapshot and delta-log decoding in memory.
#[cfg(feature = "fuzzing")]
pub fn fuzz_page_access_shard(snapshot: &[u8], log: &[u8], shard: usize, page_size: u32, now: u64) {
    let mut records = HashMap::new();
    let generation = match decode_snapshot_bytes(snapshot, shard, page_size) {
        Ok((gen, decoded)) => {
            records = decoded;
            gen
        }
        Err(_) => 1,
    };
    let _ = journal::replay_bytes(log, generation, shard, page_size, &mut records);
    for ages in records.values_mut() {
        ages.retain(|_, age| *age <= now);
    }
    // Also exercise raw record decoding directly without outer header/checksum gating.
    let mut raw_full = HashMap::new();
    let _ = apply_records(snapshot, shard, true, &mut raw_full);
    let mut raw_delta = HashMap::new();
    let _ = apply_records(log, shard, false, &mut raw_delta);
}
