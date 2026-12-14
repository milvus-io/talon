//! L1 fuzz target for `talon-journal` frame decoding, CURRENT manifest, and replay invariants.

use talon_journal::{
    fuzz_decode_current_roundtrip, fuzz_decode_frames, fuzz_encode_frame, fuzz_replay_bytes,
};
use xxhash_rust::xxh3::xxh3_64;

const MAX_FUZZ_BYTES: usize = 2 * 1024 * 1024;
const CURRENT_MAGIC: &[u8; 8] = b"TLNJCU01";

/// Exercise `talon-journal` frame parsing, checksums, torn-tail replay, and CURRENT decoding.
pub fn fuzz(data: &[u8]) {
    if data.len() > MAX_FUZZ_BYTES {
        return;
    }

    // 1. Raw frame decode & replay consistency invariants.
    if let Ok(records) = fuzz_decode_frames(data.to_vec()) {
        let mut reencoded = Vec::with_capacity(data.len());
        for (lsn, body) in &records {
            fuzz_encode_frame(&mut reencoded, *lsn, body).expect("decoded frame must re-encode");
        }
        let roundtrip = fuzz_decode_frames(reencoded).expect("re-encoded frames must decode");
        assert_eq!(records, roundtrip);

        let (strict_end, strict_records) =
            fuzz_replay_bytes(data, false, 1).expect("strict replay must accept valid frames");
        assert_eq!(strict_end, data.len() as u64);
        assert_eq!(strict_records, records);

        let (tail_end, tail_records) =
            fuzz_replay_bytes(data, true, 1).expect("tail_ok replay must accept valid frames");
        assert_eq!(tail_end, data.len() as u64);
        assert_eq!(tail_records, records);
    } else {
        let _ = fuzz_replay_bytes(data, false, 1);
        let _ = fuzz_replay_bytes(data, true, 1);
    }

    // 2. Raw CURRENT manifest decode + canonical round-trip invariant.
    if let Ok(reencoded) = fuzz_decode_current_roundtrip(data) {
        assert_eq!(reencoded.as_ref(), data);
    }

    // 3. Checksum-guided structured mutations to penetrate past xxh3_64 verification.
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    match mode % 2 {
        0 => exercise_framed_stream_and_torn_tail(rest),
        _ => exercise_signed_current(rest),
    }
}

fn exercise_framed_stream_and_torn_tail(mut input: &[u8]) {
    let mut encoded = Vec::new();
    let mut boundaries = Vec::new();
    let mut expected = Vec::new();
    let mut lsn = 1u64;

    while !input.is_empty() && expected.len() < 32 {
        let chunk_len = usize::from(input[0]).min(input.len() - 1);
        let body = &input[1..1 + chunk_len];
        input = &input[1 + chunk_len..];
        fuzz_encode_frame(&mut encoded, lsn, body).expect("bounded body encodes");
        boundaries.push(encoded.len());
        expected.push((lsn, body.to_vec()));
        lsn += 1;
    }

    if expected.is_empty() {
        return;
    }

    // Full stream must decode identically via single-frame and replay paths.
    assert_eq!(
        fuzz_decode_frames(encoded.clone()).expect("encoded stream decodes"),
        expected
    );
    let (end, replayed) = fuzz_replay_bytes(&encoded, false, 1).expect("strict replay succeeds");
    assert_eq!(end, encoded.len() as u64);
    assert_eq!(replayed, expected);

    // Torn-tail invariant: truncating inside the last frame recovers exactly the complete prefix
    // under `tail_ok = true` and fails under `tail_ok = false`.
    let prev_end = if boundaries.len() >= 2 {
        boundaries[boundaries.len() - 2]
    } else {
        0
    };
    let last_len = encoded.len() - prev_end;
    if last_len > 1 {
        let cut = prev_end + 1 + (usize::from(encoded[prev_end]) % (last_len - 1));
        let truncated = &encoded[..cut];
        assert!(fuzz_replay_bytes(truncated, false, 1).is_err());
        let (recovered_end, recovered) =
            fuzz_replay_bytes(truncated, true, 1).expect("torn tail must recover complete prefix");
        assert_eq!(recovered_end, prev_end as u64);
        assert_eq!(recovered, expected[..expected.len() - 1]);
    }

    // Corruption invariant: flipping a byte in a complete frame must fail checksum validation
    // even when `tail_ok = true`.
    let mut corrupted = encoded;
    let flip_idx = corrupted.len() - 1;
    corrupted[flip_idx] ^= 0x01;
    assert!(fuzz_decode_frames(corrupted.clone()).is_err());
    assert!(fuzz_replay_bytes(&corrupted, true, 1).is_err());
}

fn exercise_signed_current(body: &[u8]) {
    // CURRENT format is: 8-byte magic || payload (>= 56 bytes) || 8-byte xxh3_64.
    if body.len() < 56 || body.len() > 8192 {
        return;
    }
    let mut buf = Vec::with_capacity(8 + body.len() + 8);
    buf.extend_from_slice(CURRENT_MAGIC);
    buf.extend_from_slice(body);
    let checksum = xxh3_64(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());

    if let Ok(reencoded) = fuzz_decode_current_roundtrip(&buf) {
        assert_eq!(reencoded.as_ref(), buf.as_slice());
    }
}
