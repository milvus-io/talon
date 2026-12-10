//! Catalog payloads. The journal supplies checksums, framing and ordering.
use super::{DiskId, Operation};
use crate::meta::block_key::{BlockIdentity, BlockRef, ObjectRef};
use bytes::{BufMut, Bytes};
use serde::{Deserialize, Serialize};
use std::{io, str};
use talon_core::{Backend, BlockId};

// Binary tags are outside the legacy JSON object prefix.
const WHOLE: u8 = 0x80;
const PAGED: u8 = 0x81;
const BEGIN: u8 = 0x82;
const COMPLETE: u8 = 0x83;
const RESOLVE: u8 = 0x84;
const KEY_BYTES: usize = 1 + 3 * 4 + 8 + 4;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Intent {
    pub store: String,
    pub block: BlockId,
    pub operation: Operation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard: Option<u8>,
    // A live Begin derives this from the catalog. A pending snapshot retains
    // the address even if the Begin that first allocated it was compacted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_id: Option<DiskId>,
}

/// Domain records contain no physical journal framing or checkpoint generation.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) enum Record {
    WholeStore { path: String, page_size: u32 },
    PagedStore { path: String, page_size: u32 },
    Begin { intent: Intent },
    Complete { transaction: u64, allocated: u64 },
    Resolve { transaction: u64 },
}

pub(super) fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

pub(super) fn legacy(bytes: &[u8]) -> bool {
    bytes.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'{')
}

impl Record {
    pub(super) fn binary_len(&self) -> usize {
        1 + match self {
            Self::WholeStore { path, .. } | Self::PagedStore { path, .. } => 4 + path.len(),
            Self::Begin { intent } => intent.binary_len(),
            Self::Complete { .. } => 16,
            Self::Resolve { .. } => 8,
        }
    }

    pub(super) fn encode_binary(&self) -> Bytes {
        let mut out = Vec::with_capacity(self.binary_len());
        match self {
            Self::WholeStore { path, page_size } | Self::PagedStore { path, page_size } => {
                out.put_u8(if matches!(self, Self::WholeStore { .. }) {
                    WHOLE
                } else {
                    PAGED
                });
                out.put_u32_le(*page_size);
                out.extend_from_slice(path.as_bytes());
            }
            Self::Begin { intent } => {
                out.put_u8(BEGIN);
                intent.encode_binary(&mut out);
            }
            Self::Complete {
                transaction,
                allocated,
            } => {
                out.put_u8(COMPLETE);
                out.put_u64_le(*transaction);
                out.put_u64_le(*allocated);
            }
            Self::Resolve { transaction } => {
                out.put_u8(RESOLVE);
                out.put_u64_le(*transaction);
            }
        }
        debug_assert_eq!(out.len(), self.binary_len());
        out.into()
    }

    pub(super) fn decode_binary(bytes: &[u8]) -> io::Result<Self> {
        let mut input = Input(bytes);
        let tag = input.byte()?;
        let record = match tag {
            WHOLE | PAGED => {
                let page_size = input.u32()?;
                let path = input.text(input.0.len())?.to_owned();
                if tag == WHOLE {
                    Self::WholeStore { path, page_size }
                } else {
                    Self::PagedStore { path, page_size }
                }
            }
            BEGIN => Self::Begin {
                intent: Intent::decode_binary(&mut input)?,
            },
            COMPLETE => Self::Complete {
                transaction: input.u64()?,
                allocated: input.u64()?,
            },
            RESOLVE => Self::Resolve {
                transaction: input.u64()?,
            },
            _ => return Err(invalid("unsupported catalog journal format")),
        };
        input.finish()?;
        Ok(record)
    }
}

impl Intent {
    pub(super) fn binary_len(&self) -> usize {
        let key = self.block.view();
        let operation = match self.operation {
            Operation::Put { checksum, .. } => 12 + 8 * usize::from(checksum.is_some()),
            Operation::PutWhole { .. } => 8,
            Operation::DeletePage { .. } => 4,
            Operation::DeleteBlock => 0,
        };
        4 + self.store.len()
            + KEY_BYTES
            + key.object.bucket.len()
            + key.object.object_path.len()
            + key.version.len()
            + 2
            + operation
            + usize::from(self.shard.is_some())
            + 8 * usize::from(self.disk_id.is_some())
    }

    pub(super) fn encode_binary(&self, out: &mut Vec<u8>) {
        put_text(out, &self.store);
        let key = self.block.view();
        out.put_u8(key.object.backend as u8);
        put_text(out, key.object.bucket);
        put_text(out, key.object.object_path);
        put_text(out, key.version);
        out.put_u64_le(key.offset);
        out.put_u32_le(key.block_size);
        match self.operation {
            Operation::Put {
                page,
                len,
                checksum,
            } => {
                out.put_u8(if checksum.is_some() { 4 } else { 0 });
                out.put_u32_le(page);
                out.put_u64_le(len);
                if let Some(checksum) = checksum {
                    out.put_u64_le(checksum);
                }
            }
            Operation::PutWhole { len } => {
                out.put_u8(1);
                out.put_u64_le(len);
            }
            Operation::DeletePage { page } => {
                out.put_u8(2);
                out.put_u32_le(page);
            }
            Operation::DeleteBlock => out.put_u8(3),
        }
        out.put_u8(u8::from(self.shard.is_some()) | (u8::from(self.disk_id.is_some()) << 1));
        if let Some(shard) = self.shard {
            out.put_u8(shard);
        }
        if let Some(disk_id) = self.disk_id {
            out.put_u64_le(disk_id.raw());
        }
    }

    pub(super) fn decode_binary(input: &mut Input<'_>) -> io::Result<Self> {
        let store = input.string()?;
        let key = BlockRef {
            object: ObjectRef {
                backend: input.backend()?,
                bucket: input.string()?,
                object_path: input.string()?,
            },
            version: input.string()?,
            offset: input.u64()?,
            block_size: input.u32()?,
        };
        let tag = input.byte()?;
        let operation = match tag {
            0 | 4 => Operation::Put {
                page: input.u32()?,
                len: input.u64()?,
                checksum: (tag == 4).then(|| input.u64()).transpose()?,
            },
            1 => Operation::PutWhole { len: input.u64()? },
            2 => Operation::DeletePage { page: input.u32()? },
            3 => Operation::DeleteBlock,
            _ => return Err(invalid("invalid catalog operation")),
        };
        let flags = input.byte()?;
        if flags > 3 {
            return Err(invalid("invalid catalog intent flags"));
        }
        let shard = (flags & 1 != 0).then(|| input.byte()).transpose()?;
        let disk_id = (flags & 2 != 0).then(|| input.disk_id()).transpose()?;
        Ok(Self {
            store: store.to_owned(),
            block: key.materialize(),
            operation,
            shard,
            disk_id,
        })
    }
}

pub(super) fn put_text(out: &mut Vec<u8>, value: &str) {
    out.put_u32_le(value.len() as u32);
    out.extend_from_slice(value.as_bytes());
}

pub(super) struct Input<'a>(pub(super) &'a [u8]);

impl<'a> Input<'a> {
    pub(super) fn take(&mut self, len: usize) -> io::Result<&'a [u8]> {
        let (part, rest) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| invalid("truncated catalog payload"))?;
        self.0 = rest;
        Ok(part)
    }

    pub(super) fn byte(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(super) fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    pub(super) fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    pub(super) fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    pub(super) fn text(&mut self, len: usize) -> io::Result<&'a str> {
        str::from_utf8(self.take(len)?).map_err(invalid)
    }

    pub(super) fn string(&mut self) -> io::Result<&'a str> {
        let len = self.u32()? as usize;
        self.text(len)
    }

    pub(super) fn disk_id(&mut self) -> io::Result<DiskId> {
        DiskId::from_raw(self.u64()?).ok_or_else(|| invalid("invalid catalog disk ID"))
    }

    pub(super) fn backend(&mut self) -> io::Result<Backend> {
        Backend::from_tag(self.byte()?).ok_or_else(|| invalid("invalid catalog backend"))
    }

    pub(super) fn finish(self) -> io::Result<()> {
        if !self.0.is_empty() {
            return Err(invalid("trailing catalog payload bytes"));
        }
        Ok(())
    }
}
