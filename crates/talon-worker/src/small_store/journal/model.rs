//! Packed metadata codecs and the adapter that applies them to resident rows.
use super::{format, invalid, snapshot};
use crate::residency::packed::{
    catalog::LiveCatalog,
    checksum_len, key_codec,
    records::key_hash,
    segments::{EncodedRecord, Event},
};
use bytes::Bytes;
use std::io;

const INSERT_LEGACY: u8 = 0;
const INSERT_WITH_TRAILER: u8 = 9;

pub(super) fn encode(event: &Event) -> io::Result<Vec<u8>> {
    let mut b = Vec::new();
    match event {
        Event::ReplayInsert { .. } => return Err(invalid("cannot append a decoded insert")),
        Event::SetNext { next } => {
            b.push(5);
            b.extend_from_slice(&next.to_le_bytes());
        }
        Event::Insert {
            slot,
            segment,
            offset,
            record,
        } => {
            b.push(if record.checksum.is_some() {
                INSERT_LEGACY
            } else {
                INSERT_WITH_TRAILER
            });
            for n in [*slot as u64, *segment, *offset, record.len] {
                b.extend_from_slice(&n.to_le_bytes());
            }
            if let Some(checksum) = record.checksum {
                b.extend_from_slice(&checksum.to_le_bytes());
            }
            format::encode_key(&mut b, &record.key)?;
        }
        Event::Delete { segment, offset } => {
            b.push(1);
            b.extend_from_slice(&segment.to_le_bytes());
            b.extend_from_slice(&offset.to_le_bytes());
        }
        Event::Seal { segment } => {
            b.push(2);
            b.extend_from_slice(&segment.to_le_bytes());
        }
        Event::Flush {
            segment,
            durable_end,
        } => {
            b.push(6);
            b.extend_from_slice(&segment.to_le_bytes());
            b.extend_from_slice(&durable_end.to_le_bytes());
        }
        Event::Recover { segment } => {
            b.push(7);
            b.extend_from_slice(&segment.to_le_bytes());
        }
        Event::Replace { old, new } => {
            b.push(3);
            b.extend_from_slice(&old.to_le_bytes());
            b.extend_from_slice(&new.unwrap_or(0).to_le_bytes());
        }
    }
    Ok(b)
}

pub(super) fn decode(mut b: &[u8]) -> io::Result<Event> {
    let kind = take_byte(&mut b)?;
    let event = match kind {
        5 => Event::SetNext {
            next: format::u64(&mut b)?,
        },
        INSERT_LEGACY | INSERT_WITH_TRAILER => {
            let slot = usize::try_from(format::u64(&mut b)?)
                .map_err(|_| invalid("stream slot overflow"))?;
            let segment = format::u64(&mut b)?;
            let offset = format::u64(&mut b)?;
            let len = format::u64(&mut b)?;
            let checksum = if kind == INSERT_LEGACY {
                Some(format::u64(&mut b)?)
            } else {
                None
            };
            let id = format::view(b)?;
            if len > 128 << 20 || !id.valid_extent(len) {
                return Err(invalid("journal extent"));
            }
            let record = EncodedRecord {
                key: key_codec::encode(&id),
                key_len: b.len(),
                hash: key_hash(&id),
                len,
                checksum,
            };
            b = &[];
            Event::ReplayInsert {
                slot,
                segment,
                offset,
                record,
            }
        }
        1 => Event::Delete {
            segment: format::u64(&mut b)?,
            offset: format::u64(&mut b)?,
        },
        2 => Event::Seal {
            segment: format::u64(&mut b)?,
        },
        6 => Event::Flush {
            segment: format::u64(&mut b)?,
            durable_end: format::u64(&mut b)?,
        },
        7 => Event::Recover {
            segment: format::u64(&mut b)?,
        },
        3 => {
            let old = format::u64(&mut b)?;
            let new = format::u64(&mut b)?;
            Event::Replace {
                old,
                new: (new != 0).then_some(new),
            }
        }
        _ => return Err(invalid("journal operation")),
    };
    if !b.is_empty() {
        return Err(invalid("journal trailing bytes"));
    }
    Ok(event)
}

fn take_byte(b: &mut &[u8]) -> io::Result<u8> {
    let (&first, rest) = b
        .split_first()
        .ok_or_else(|| invalid("missing operation"))?;
    *b = rest;
    Ok(first)
}

pub(super) struct JournalMachine {
    pub(super) catalog: LiveCatalog,
    restore: Option<snapshot::Restore>,
}

impl JournalMachine {
    pub(super) fn new(catalog: LiveCatalog) -> Self {
        Self {
            catalog,
            restore: Some(snapshot::Restore::default()),
        }
    }
}

impl talon_journal::Machine for JournalMachine {
    type Record = Event;
    type SnapshotRecord = snapshot::SnapshotRecord;
    type Snapshot = snapshot::Snapshot;
    fn encoded_len(event: &Event) -> io::Result<usize> {
        Ok(match event {
            Event::ReplayInsert { .. } => return Err(invalid("cannot append a decoded insert")),
            Event::Insert { record, .. } => {
                41 + format::key_len(&record.key) - checksum_len(record.checksum) as usize
            }
            Event::Delete { .. } | Event::Replace { .. } | Event::Flush { .. } => 17,
            Event::Seal { .. } | Event::SetNext { .. } | Event::Recover { .. } => 9,
        })
    }
    fn encode(event: &Event) -> io::Result<Bytes> {
        encode(event).map(Bytes::from)
    }
    fn decode(bytes: &[u8]) -> io::Result<Event> {
        decode(bytes)
    }
    fn apply(&mut self, lsn: u64, event: Event) -> io::Result<()> {
        self.catalog.apply_event(lsn, event)
    }

    fn snapshot(&self) -> io::Result<Self::Snapshot> {
        Ok(snapshot::Snapshot::new(self.catalog.model_cut()))
    }

    fn decode_snapshot(bytes: &[u8]) -> io::Result<Self::SnapshotRecord> {
        snapshot::decode(bytes)
    }

    fn restore(&mut self, record: Self::SnapshotRecord) -> io::Result<()> {
        self.restore
            .as_mut()
            .ok_or_else(|| invalid("snapshot already installed"))?
            .apply(record)
    }

    fn finish_snapshot_restore(&mut self) -> io::Result<()> {
        let restored = self
            .restore
            .take()
            .ok_or_else(|| invalid("snapshot restore already finished"))?
            .finish()?;
        self.catalog.install_snapshot(restored);
        Ok(())
    }
}
