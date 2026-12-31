//! Resident packed-object metadata and the locators used by its readers.
pub(crate) mod catalog;
pub(crate) mod dirty;
pub(crate) mod format;
pub(crate) mod key;
pub(crate) mod key_codec;
mod keys;
pub(crate) mod recency;
pub(crate) mod records;
pub(crate) mod segments;
mod tickets;

use std::collections::HashMap;
use std::os::fd::OwnedFd;
use std::path::PathBuf;
use std::sync::{Arc, Weak};

pub(crate) type Address = (u64, u64);

pub(crate) const CHECKSUM_BYTES: u64 = size_of::<u64>() as u64;

pub(crate) fn checksum_len(legacy_checksum: Option<u64>) -> u64 {
    if legacy_checksum.is_none() {
        CHECKSUM_BYTES
    } else {
        0
    }
}

/// Only writers and borrowed readers retain descriptors. Sealed locators keep
/// a weak reference, so idle segments consume no fds regardless of their count.
pub(crate) struct SegmentFile {
    pub(crate) path: PathBuf,
    pub(crate) fd: tokio::sync::RwLock<Weak<OwnedFd>>,
}
pub(crate) struct CopiedRecord {
    pub(crate) new_offset: u64,
    pub(crate) charge: u64,
    pub(crate) stored_len: u64,
}

/// The durable destination and the copy's existing old-offset map.
pub(crate) struct SegmentReplacement<'a> {
    pub id: u64,
    pub file: &'a Arc<SegmentFile>,
    pub durable_end: u64,
    pub records: &'a HashMap<u64, CopiedRecord>,
}
