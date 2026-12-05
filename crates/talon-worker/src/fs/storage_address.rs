//! Durable storage identities and their on-disk address space.
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    num::NonZeroU64,
    path::{Path, PathBuf},
};

/// The legacy block identity selects the on-disk two-hex-digit shard.
pub(crate) fn disk_shard(id: &talon_core::BlockId) -> usize {
    let mut hash = DefaultHasher::new();
    id.hash(&mut hash);
    (hash.finish() >> 56) as usize
}

/// A block's shard and first durable Begin sequence, local to one catalog.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub(crate) struct DiskId(NonZeroU64);

impl DiskId {
    const SEQUENCE_MASK: u64 = (1 << 56) - 1;

    pub(crate) fn new(sequence: u64, shard: u8) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (1..=Self::SEQUENCE_MASK).contains(&sequence),
            "invalid disk ID sequence"
        );
        Ok(Self(
            NonZeroU64::new((u64::from(shard) << 56) | sequence).unwrap(),
        ))
    }

    pub(crate) fn from_raw(raw: u64) -> Option<Self> {
        NonZeroU64::new(raw)
            .filter(|id| id.get() & Self::SEQUENCE_MASK != 0)
            .map(Self)
    }

    pub(crate) fn raw(self) -> u64 {
        self.0.get()
    }

    pub(crate) fn shard(self) -> usize {
        (self.raw() >> 56) as usize
    }

    pub(crate) fn sequence(self) -> u64 {
        self.0.get() & Self::SEQUENCE_MASK
    }

    pub(crate) fn path(self, root: &Path, extension: &str) -> PathBuf {
        let id = self.0.get();
        let shard = id >> 56;
        root.join(format!("{shard:02x}"))
            .join(format!("disk-{id:016x}.{extension}"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StoreKind {
    Whole,
    Paged,
}

impl StoreKind {
    pub fn path(self) -> &'static str {
        match self {
            Self::Whole => "whole",
            Self::Paged => "paged",
        }
    }

    pub fn from_path(path: &str) -> Option<Self> {
        match path {
            "whole" => Some(Self::Whole),
            "paged" => Some(Self::Paged),
            _ => None,
        }
    }
}
