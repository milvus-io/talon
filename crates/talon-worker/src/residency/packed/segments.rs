//! Copy-on-write segment metadata changed by packed catalog events.
use super::{
    checksum_len, format, key_codec,
    records::{key_hash, Record, Records},
};
use format::invalid;
use std::{collections::BTreeMap, io, sync::Arc};

#[derive(Clone)]
pub(crate) struct SegmentMeta {
    pub slot: usize,
    pub bytes: u64,
    pub durable_end: u64,
    pub metadata: u64,
    pub sealed: bool,
    pub records: Records,
}

impl SegmentMeta {
    pub fn recovered_metadata(&self) -> u64 {
        if self.sealed {
            self.metadata
        } else {
            let mut scratch = Vec::new();
            8 + (0..self.records.position(self.durable_end))
                .filter_map(|row| self.records.metadata(row).map(|meta| (row, meta)))
                .map(|(row, meta)| {
                    let key = self.records.encoded_key(row, &mut scratch);
                    format::metadata_bytes_for_key_len(key_codec::logical_len(key))
                        - checksum_len(meta.checksum)
                })
                .sum::<u64>()
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Model {
    pub segments: BTreeMap<u64, Arc<SegmentMeta>>,
    pub next: u64,
}

pub(crate) struct EncodedRecord {
    pub(crate) key: Vec<u8>,
    pub(crate) len: u64,
    pub(crate) checksum: Option<u64>,
    pub(crate) hash: u32,
    pub(crate) key_len: usize,
}

pub(crate) enum Event {
    Insert {
        slot: usize,
        segment: u64,
        offset: u64,
        record: Record,
    },
    ReplayInsert {
        slot: usize,
        segment: u64,
        offset: u64,
        record: EncodedRecord,
    },
    Delete {
        segment: u64,
        offset: u64,
    },
    Seal {
        segment: u64,
    },
    Flush {
        segment: u64,
        durable_end: u64,
    },
    Recover {
        segment: u64,
    },
    SetNext {
        next: u64,
    },
    Replace {
        old: u64,
        new: Option<u64>,
    },
}

impl Model {
    pub fn apply(&mut self, event: Event) -> io::Result<()> {
        match event {
            Event::SetNext { next } => {
                if next == 0 {
                    return Err(invalid("zero segment allocator"));
                }
                self.next = self.next.max(next);
            }
            Event::Insert {
                slot,
                segment,
                offset,
                record,
            } => {
                use super::key::SmallIdentity;
                format::validate_key(&record.key)?;
                if !record.key.view().valid_extent(record.len) || record.len > 128 << 20 {
                    return Err(invalid("journal extent"));
                }
                self.insert(
                    slot,
                    segment,
                    offset,
                    EncodedRecord {
                        key: key_codec::encode(&record.key),
                        key_len: format::key_len(&record.key),
                        hash: key_hash(&record.key),
                        len: record.len,
                        checksum: record.checksum,
                    },
                )?;
            }
            Event::ReplayInsert {
                slot,
                segment,
                offset,
                record,
            } => {
                self.insert(slot, segment, offset, record)?;
            }
            Event::Delete { segment, offset } => {
                let s = Arc::make_mut(
                    self.segments
                        .get_mut(&segment)
                        .ok_or_else(|| invalid("delete missing segment"))?,
                );
                if s.records.remove(&offset).is_none() {
                    return Err(invalid("delete missing record"));
                }
                s.metadata += 21;
            }
            Event::Seal { segment } => {
                let s = self
                    .segments
                    .get_mut(&segment)
                    .ok_or_else(|| invalid("seal missing segment"))?;
                Self::seal(s);
            }
            Event::Flush {
                segment,
                durable_end,
            } => {
                let s = Arc::make_mut(
                    self.segments
                        .get_mut(&segment)
                        .ok_or_else(|| invalid("flush missing segment"))?,
                );
                if s.sealed
                    || durable_end == 0
                    || durable_end < s.durable_end
                    || durable_end > s.bytes
                    || s.records.crosses(durable_end)
                {
                    return Err(invalid("invalid durable segment boundary"));
                }
                s.durable_end = durable_end;
            }
            Event::Recover { segment } => {
                let s = Arc::make_mut(
                    self.segments
                        .get_mut(&segment)
                        .ok_or_else(|| invalid("recover missing segment"))?,
                );
                if s.sealed || s.durable_end == 0 {
                    return Err(invalid("invalid segment recovery"));
                }
                s.metadata = s.recovered_metadata();
                s.records.retain_before(s.durable_end);
                s.bytes = s.durable_end;
                s.sealed = true;
                s.records.seal();
            }
            Event::Replace { old, new } => {
                if let Some(new) = new {
                    if old == new {
                        return Err(invalid("self relocation"));
                    }
                    let s = self
                        .segments
                        .get_mut(&new)
                        .ok_or_else(|| invalid("replacement missing segment"))?;
                    Self::seal(s);
                }
                // Empty standby/active files have no Insert record.
                self.segments.remove(&old);
            }
        }
        Ok(())
    }

    fn seal(s: &mut Arc<SegmentMeta>) {
        if !s.sealed {
            let s = Arc::make_mut(s);
            s.durable_end = s.bytes;
            s.sealed = true;
            s.records.seal();
        }
    }

    fn insert(
        &mut self,
        slot: usize,
        segment: u64,
        offset: u64,
        record: EncodedRecord,
    ) -> io::Result<()> {
        if segment == 0 {
            return Err(invalid("zero segment id"));
        }
        self.next = self.next.max(
            segment
                .checked_add(1)
                .ok_or_else(|| invalid("segment id overflow"))?,
        );
        let s = Arc::make_mut(self.segments.entry(segment).or_insert_with(|| {
            Arc::new(SegmentMeta {
                slot,
                bytes: 0,
                durable_end: 0,
                metadata: 8,
                sealed: false,
                records: Records::default(),
            })
        }));
        if s.slot != slot || s.sealed || offset < s.durable_end {
            return Err(invalid("insert into sealed/wrong stream"));
        }
        let stored_len = record.len + checksum_len(record.checksum);
        let end = offset
            .checked_add(stored_len)
            .ok_or_else(|| invalid("extent overflow"))?;
        if s.records.overlaps(offset, stored_len) {
            return Err(invalid("overlapping journal extent"));
        }
        s.records.insert_encoded(
            offset,
            record.len,
            record.checksum,
            record.hash,
            &record.key,
        )?;
        s.bytes = s.bytes.max(end);
        s.metadata +=
            format::metadata_bytes_for_key_len(record.key_len) - checksum_len(record.checksum);
        Ok(())
    }
}
