//! The header describes all stores and counts logical rows, not frames.
//! Each row batch carries its own object prefixes for independent decoding.
use super::{
    codec::{put_text, Input},
    model::{invalid, Intent, State},
    rows::{Slab, StoreKind},
    DiskId,
};
use crate::block_key::{BlockIdentity, BlockKey, BlockRef, ObjectRef};
use bytes::{BufMut, Bytes};
use std::collections::{hash_map::Entry, HashMap};
use std::io;

const HEADER: u8 = 0x90;
const ROWS: u8 = 0x91;
const PENDING: u8 = 0x92;
const BATCH_BYTES: usize = 128 << 10;
const BATCH_ROWS: usize = 1024;
const MAX_PAYLOAD: usize = 16 << 20;
const ROW_BYTES: usize = 1 + 2 + 8 + 4 + 8 + 4 + 2 + 2 * 4;
const PAGE_BYTES: usize = 12;
const FRAME_HEADER: usize = 5;
const PREFIX_BYTES: usize = 1 + 2 * 4;
const SNAPSHOT_PAGES: usize = 1024;

pub(super) struct Header {
    pub(super) whole: bool,
    pub(super) page_size: u32,
    pub(super) blocks: u64,
    pub(super) pending: u64,
}

/// Slab references freeze the checkpoint cut while mutations copy touched rows.
pub(super) struct Snapshot {
    header: Option<Header>,
    slabs: std::vec::IntoIter<Slab>,
    pending: std::vec::IntoIter<(u64, Intent)>,
    slot: usize,
    after: Option<u32>,
    written: usize,
}

impl Snapshot {
    pub(super) fn new(state: &State) -> Self {
        let pending = state.live.pending.read().unwrap();
        let pending = &pending.transactions;
        let directory = state.live.directory.read().unwrap();
        let mut slabs: Vec<_> = directory.rows.slabs().collect();
        let overlap: Slab = directory.rows.overlap().map(Some).collect();
        if !overlap.is_empty() {
            slabs.push(overlap);
        }
        Self {
            header: Some(Header {
                whole: state.stores.contains_key("whole"),
                page_size: state.stores.get("paged").map_or(0, |store| store.page_size),
                blocks: 0,
                pending: pending.len() as u64,
            }),
            slabs: slabs.into_iter(),
            pending: pending
                .iter()
                .map(|(&id, intent)| (id, (**intent).clone()))
                .collect::<Vec<_>>()
                .into_iter(),
            slot: 0,
            after: None,
            written: 0,
        }
    }

    fn batch(&mut self) -> io::Result<Option<Bytes>> {
        let mut rows = Vec::new();
        let mut dictionary = Vec::new();
        let mut prefixes = HashMap::new();
        let mut count = 0;
        let mut expanded = FRAME_HEADER;
        let mut consumed = 0;
        'batch: for slab in self.slabs.as_slice() {
            while let Some(row) = slab.get(self.slot) {
                let Some(row) = row.as_ref().filter(|row| row.geometry.disk_id.is_some()) else {
                    self.slot += 1;
                    continue;
                };
                let key = row.id.view();
                let (path, suffix) = key
                    .object
                    .object_path
                    .rsplit_once('/')
                    .map_or(("", key.object.object_path), |(dir, suffix)| {
                        (&key.object.object_path[..dir.len() + 1], suffix)
                    });
                let prefix = ObjectRef {
                    object_path: path,
                    ..key.object
                };
                let key_bytes = ROW_BYTES
                    + PREFIX_BYTES
                    + key.object.bucket.len()
                    + key.object.object_path.len()
                    + key.version.len();
                let pages = (row.geometry.page_count() - self.written)
                    .min(SNAPSHOT_PAGES)
                    .min(MAX_PAYLOAD.saturating_sub(FRAME_HEADER + key_bytes) / PAGE_BYTES);
                if pages == 0 {
                    return Err(invalid("catalog snapshot row exceeds frame limit"));
                }
                let row_bytes = key_bytes + PAGE_BYTES * pages;
                if count != 0 && (count == BATCH_ROWS || expanded + row_bytes > BATCH_BYTES) {
                    break 'batch;
                }
                let next_prefix = prefixes.len() as u16;
                let prefix_id = match prefixes.entry(prefix) {
                    Entry::Occupied(entry) => *entry.get(),
                    Entry::Vacant(entry) => {
                        dictionary.put_u8(prefix.backend as u8);
                        put_text(&mut dictionary, prefix.bucket);
                        put_text(&mut dictionary, prefix.object_path);
                        *entry.insert(next_prefix)
                    }
                };
                let whole = row.geometry.kind() == Some(StoreKind::Whole);
                rows.put_u8(u8::from(whole) | (u8::from(self.after.is_some()) << 1));
                rows.put_u16_le(prefix_id);
                rows.put_u64_le(key.offset);
                rows.put_u32_le(key.block_size);
                rows.put_u64_le(row.geometry.disk_id.unwrap().raw());
                rows.put_u32_le(row.geometry.len() as u32);
                put_text(&mut rows, suffix);
                put_text(&mut rows, key.version);
                rows.put_u16_le(pages as u16);
                for (page, bytes) in row.geometry.pages_after(self.after).take(pages) {
                    rows.put_u32_le(page);
                    rows.put_u64_le(bytes);
                    self.after = Some(page);
                }
                self.written += pages;
                if self.written == row.geometry.page_count() {
                    self.slot += 1;
                    self.after = None;
                    self.written = 0;
                }
                expanded += row_bytes;
                count += 1;
            }
            self.slot = 0;
            consumed += 1;
        }
        let prefix_count = prefixes.len();
        for _ in 0..consumed {
            self.slabs.next();
        }
        if count == 0 {
            return Ok(None);
        }
        let mut out = Vec::with_capacity(FRAME_HEADER + dictionary.len() + rows.len());
        out.put_u8(ROWS);
        out.put_u16_le(count as u16);
        out.put_u16_le(prefix_count as u16);
        out.extend_from_slice(&dictionary);
        out.extend_from_slice(&rows);
        Ok(Some(out.into()))
    }
}

impl Iterator for Snapshot {
    type Item = io::Result<Bytes>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(header) = self.header.take() {
            // Count on the encoder thread, without walking page arrays or
            // extending the writer's checkpoint cut.
            let blocks = self
                .slabs
                .as_slice()
                .iter()
                .flat_map(|slab| slab.iter().flatten())
                .filter(|row| row.geometry.disk_id.is_some())
                .count() as u64;
            let mut out = Vec::with_capacity(22);
            out.put_u8(HEADER);
            out.put_u8(u8::from(header.whole));
            out.put_u32_le(header.page_size);
            out.put_u64_le(blocks);
            out.put_u64_le(header.pending);
            return Some(Ok(out.into()));
        }
        match self.batch() {
            Ok(Some(batch)) => return Some(Ok(batch)),
            Err(error) => return Some(Err(error)),
            Ok(None) => {}
        }
        let (transaction, intent) = self.pending.next()?;
        let mut out = Vec::with_capacity(9 + intent.binary_len());
        out.put_u8(PENDING);
        out.put_u64_le(transaction);
        intent.encode_binary(&mut out);
        Some(Ok(out.into()))
    }
}

pub(super) enum Record {
    Header(Header),
    Rows(Vec<Row>),
    Pending(u64, Intent),
}

pub(super) struct Row {
    pub(super) kind: StoreKind,
    pub(super) continuation: bool,
    pub(super) id: BlockKey,
    pub(super) disk_id: DiskId,
    pub(super) len: u64,
    pub(super) pages: Vec<(u32, u64)>,
}

pub(super) fn decode(bytes: &[u8]) -> io::Result<Record> {
    let mut input = Input(bytes);
    let record = match input.byte()? {
        HEADER => {
            let whole = input.byte()?;
            if whole > 1 {
                return Err(invalid("invalid catalog snapshot whole store flag"));
            }
            let page_size = input.u32()?;
            let blocks = input.u64()?;
            let pending = input.u64()?;
            if blocks > u64::from(u32::MAX - 1) * 2 {
                return Err(invalid("catalog snapshot block count exceeds handle range"));
            }
            Record::Header(Header {
                whole: whole != 0,
                page_size,
                blocks,
                pending,
            })
        }
        ROWS => Record::Rows(decode_rows(&mut input)?),
        PENDING => Record::Pending(input.u64()?, Intent::decode_binary(&mut input)?),
        _ => return Err(invalid("unsupported catalog snapshot format")),
    };
    input.finish()?;
    Ok(record)
}

fn decode_rows(input: &mut Input<'_>) -> io::Result<Vec<Row>> {
    let count = usize::from(input.u16()?);
    let prefixes = usize::from(input.u16()?);
    if count == 0
        || count > BATCH_ROWS
        || prefixes == 0
        || prefixes > count
        || input.0.len() < count * (ROW_BYTES + PAGE_BYTES) + prefixes * PREFIX_BYTES
        || input.0.len() > MAX_PAYLOAD - FRAME_HEADER
    {
        return Err(invalid("catalog snapshot batch bounds"));
    }
    let mut dictionary = Vec::with_capacity(prefixes);
    for _ in 0..prefixes {
        dictionary.push(ObjectRef {
            backend: input.backend()?,
            bucket: input.string()?,
            object_path: input.string()?,
        });
    }
    let mut expanded = FRAME_HEADER;
    let mut rows = Vec::with_capacity(count);
    let mut path = String::new();
    for _ in 0..count {
        let flags = input.byte()?;
        if flags > 3 {
            return Err(invalid("invalid catalog snapshot row flags"));
        }
        let prefix = dictionary
            .get(usize::from(input.u16()?))
            .ok_or_else(|| invalid("invalid catalog snapshot prefix index"))?;
        let offset = input.u64()?;
        let block_size = input.u32()?;
        let disk_id = input.disk_id()?;
        let len = u64::from(input.u32()?);
        let suffix = input.string()?;
        let version = input.string()?;
        let pages = usize::from(input.u16()?);
        if pages == 0 || pages > SNAPSHOT_PAGES || input.0.len() < pages * PAGE_BYTES {
            return Err(invalid("catalog snapshot page chunk bounds"));
        }
        expanded += ROW_BYTES
            + PREFIX_BYTES
            + prefix.bucket.len()
            + prefix.object_path.len()
            + suffix.len()
            + version.len()
            + pages * PAGE_BYTES;
        if expanded > if count == 1 { MAX_PAYLOAD } else { BATCH_BYTES } {
            return Err(invalid("catalog snapshot expanded batch exceeds limit"));
        }
        path.clear();
        path.push_str(prefix.object_path);
        path.push_str(suffix);
        let id = BlockKey::new(&BlockRef {
            object: ObjectRef {
                object_path: &path,
                ..*prefix
            },
            offset,
            block_size,
            version,
        });
        let mut allocations = Vec::with_capacity(pages);
        for _ in 0..pages {
            let page = input.u32()?;
            let bytes = input.u64()?;
            if allocations.last().is_some_and(|&(last, _)| page <= last) {
                return Err(invalid("catalog snapshot pages out of order"));
            }
            allocations.push((page, bytes));
        }
        rows.push(Row {
            kind: if flags & 1 != 0 {
                StoreKind::Whole
            } else {
                StoreKind::Paged
            },
            continuation: flags & 2 != 0,
            id,
            disk_id,
            len,
            pages: allocations,
        });
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{model, Operation};
    use talon_core::{Backend, BlockId, ObjectId, Version};
    use talon_journal::Machine;

    #[test]
    fn snapshot_batches_share_prefixes_and_check_bounds_before_restore() {
        let mut state = State::default();
        state
            .apply(
                1,
                model::Record::PagedStore {
                    path: "paged".into(),
                    page_size: 4,
                },
            )
            .unwrap();
        let prefix = "目录/".repeat(32);
        for index in 0..12 {
            let id = BlockId::new(
                ObjectId::new(Backend::S3, "bucket", format!("{prefix}{index}")),
                index * 16,
                16,
                Version::new("v\0λ"),
            );
            state.live.directory.write().unwrap().apply(
                &id,
                StoreKind::Paged,
                &Operation::Put { page: 0, len: 16 },
                DiskId::new(2 + index, 0).ok(),
                Some(4096),
            );
        }
        let frames: Vec<_> = state.snapshot().unwrap().map(Result::unwrap).collect();
        let [header, batch] = frames.as_slice() else {
            panic!("expected header and one row batch")
        };
        assert_eq!(batch[0], ROWS);
        assert_eq!(&batch[1..5], &[12, 0, 1, 0]);
        assert!(
            batch.len() < 1024,
            "dictionary should encode the long Unicode prefix once"
        );

        let decode = |bytes: &[u8]| State::decode_snapshot(bytes).unwrap();
        let mut replayed = State::default();
        assert!(replayed.restore(decode(batch)).is_err());
        replayed.restore(decode(header)).unwrap();
        replayed.restore(decode(batch)).unwrap();
        replayed.finish_snapshot_restore().unwrap();
        assert_eq!(replayed.entries("paged").unwrap().unwrap().len(), 12);

        let mut short = State::default();
        short.restore(decode(header)).unwrap();
        assert!(short.finish_snapshot_restore().is_err());
        let mut missing_pending = header.to_vec();
        missing_pending[14..22].copy_from_slice(&1u64.to_le_bytes());
        let mut short = State::default();
        short.restore(decode(&missing_pending)).unwrap();
        short.restore(decode(batch)).unwrap();
        assert!(short.finish_snapshot_restore().is_err());
        let mut exaggerated = header.to_vec();
        exaggerated[6..14].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(State::decode_snapshot(&exaggerated).is_err());
        // A plausible claim still has only a bounded speculative reservation.
        exaggerated[6..14].copy_from_slice(&u64::from(u32::MAX - 1).to_le_bytes());
        let mut short = State::default();
        short.restore(decode(&exaggerated)).unwrap();
        assert!(short.finish_snapshot_restore().is_err());

        let mut prefix_input = Input(&batch[5..]);
        prefix_input.backend().unwrap();
        prefix_input.string().unwrap();
        prefix_input.string().unwrap();
        let row = batch.len() - prefix_input.0.len();
        let page_count = row + ROW_BYTES - 2 + 1 + "v\0λ".len();
        for (offset, bytes) in [
            (1, u16::MAX.to_le_bytes().to_vec()),          // row count
            (3, 13u16.to_le_bytes().to_vec()),             // prefix count
            (6, u32::MAX.to_le_bytes().to_vec()),          // prefix string length
            (row + 1, 1u16.to_le_bytes().to_vec()),        // prefix index
            (page_count, 0u16.to_le_bytes().to_vec()),     // page count
            (page_count, u16::MAX.to_le_bytes().to_vec()), // page count
        ] {
            let mut invalid = batch.to_vec();
            invalid[offset..offset + bytes.len()].copy_from_slice(&bytes);
            assert!(State::decode_snapshot(&invalid).is_err(), "offset {offset}");
        }
        assert!(State::decode_snapshot(&batch[..batch.len() - 1]).is_err());

        // Header counts logical blocks, including an overlap, but exclude
        // continuation chunks. Valid frames with excess counts fail restore.
        let mut invalid = header.to_vec();
        invalid[6..14].copy_from_slice(&11u64.to_le_bytes());
        let mut short = State::default();
        short.restore(decode(&invalid)).unwrap();
        assert!(short.restore(decode(batch)).is_err());
    }
}
