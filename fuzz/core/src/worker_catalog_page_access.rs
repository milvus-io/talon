//! L1 fuzz target for `talon-worker` File Catalog WAL/snapshot recovery and page-access shards.

use talon_worker::{
    fuzz_catalog_record, fuzz_catalog_recovery, fuzz_catalog_snapshot_record,
    fuzz_page_access_shard,
};
use xxhash_rust::xxh3::xxh3_64;

const MAX_FUZZ_BYTES: usize = 512 * 1024;
const SHARD_MAGIC: &[u8; 8] = b"TLNSHR04";
const LOG_MAGIC: &[u8; 8] = b"TLNPAL03";

/// Exercise File Catalog binary/JSON WAL & snapshot decoders and page-access shard recovery.
pub fn fuzz(data: &[u8]) {
    if data.len() > MAX_FUZZ_BYTES {
        return;
    }

    // Always test single-frame WAL and snapshot decoding on raw input.
    fuzz_catalog_record(data);
    fuzz_catalog_snapshot_record(data);

    let Some((&selector, rest)) = data.split_first() else {
        return;
    };
    match selector % 4 {
        0 => exercise_catalog_recovery(rest),
        1 => exercise_page_access_shard(rest),
        2 => {
            // Exercise both raw recovery (single snapshot + single WAL) and raw page access.
            fuzz_catalog_recovery(&[rest], &[(1, rest)]);
            fuzz_page_access_shard(rest, rest, 0, 4096, u64::MAX);
        }
        _ => {
            exercise_catalog_recovery(rest);
            exercise_page_access_shard(rest);
        }
    }
}

fn exercise_catalog_recovery(mut input: &[u8]) {
    if input.len() < 2 {
        return;
    }
    let snap_count = usize::from(input[0] % 8);
    let wal_count = usize::from(input[1] % 16);
    input = &input[2..];

    let mut snapshot_frames = Vec::with_capacity(snap_count);
    for _ in 0..snap_count {
        let Some(frame) = take_len_prefixed(&mut input) else {
            break;
        };
        fuzz_catalog_snapshot_record(frame);
        snapshot_frames.push(frame);
    }

    let mut wal_frames = Vec::with_capacity(wal_count);
    for lsn in (1u64..).take(wal_count) {
        let Some(frame) = take_len_prefixed(&mut input) else {
            break;
        };
        fuzz_catalog_record(frame);
        wal_frames.push((lsn, frame));
    }

    if !snapshot_frames.is_empty() || !wal_frames.is_empty() {
        fuzz_catalog_recovery(&snapshot_frames, &wal_frames);
    }
}

fn exercise_page_access_shard(input: &[u8]) {
    if input.len() < 4 {
        return;
    }
    let shard = usize::from(input[0]);
    let page_size = match input[1] % 4 {
        0 => 4096,
        1 => 65536,
        2 => 16,
        _ => 1 << 20,
    };
    let now = u64::from(u16::from_le_bytes([input[2], input[3]]));
    let rest = &input[4..];

    let split = rest.len() / 2;
    let (raw_snap, raw_log) = rest.split_at(split);

    // 1. Raw untrusted bytes directly into snapshot + log parsers.
    fuzz_page_access_shard(raw_snap, raw_log, shard, page_size, now);

    // 2. Checksum-signed TLNSHR04 snapshot + TLNPAL03 delta log frames to penetrate past checksums.
    let generation = 1u64;
    let mut signed_snap = Vec::with_capacity(20 + raw_snap.len() + 8);
    signed_snap.extend_from_slice(SHARD_MAGIC);
    signed_snap.extend_from_slice(&generation.to_le_bytes());
    signed_snap.extend_from_slice(&page_size.to_le_bytes());
    signed_snap.extend_from_slice(raw_snap);
    let snap_hash = xxh3_64(&signed_snap);
    signed_snap.extend_from_slice(&snap_hash.to_le_bytes());

    let mut signed_log = Vec::with_capacity(20 + 12 + raw_log.len());
    signed_log.extend_from_slice(LOG_MAGIC);
    signed_log.extend_from_slice(&generation.to_le_bytes());
    signed_log.extend_from_slice(&page_size.to_le_bytes());
    if !raw_log.is_empty() {
        signed_log.extend_from_slice(&(raw_log.len() as u32).to_le_bytes());
        signed_log.extend_from_slice(&xxh3_64(raw_log).to_le_bytes());
        signed_log.extend_from_slice(raw_log);
    }

    fuzz_page_access_shard(&signed_snap, &signed_log, shard, page_size, now);

    // Also exercise torn-tail delta log truncation at an arbitrary byte offset.
    if signed_log.len() > 21 {
        let cut = 20 + (usize::from(input[0]) % (signed_log.len() - 20));
        fuzz_page_access_shard(&signed_snap, &signed_log[..cut], shard, page_size, now);
    }
}

fn take_len_prefixed<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    if input.len() < 2 {
        return None;
    }
    let len = usize::from(u16::from_le_bytes([input[0], input[1]]));
    let rest = &input[2..];
    let take = len.min(rest.len());
    let (frame, tail) = rest.split_at(take);
    *input = tail;
    Some(frame)
}
