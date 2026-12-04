//! Framing for packed access checkpoints.
use std::io::{self, Write};

pub(super) use crate::residency::packed::format::*;

pub(super) fn frame(file: &mut impl Write, body: &[u8]) -> io::Result<()> {
    file.write_all(&(body.len() as u32).to_le_bytes())?;
    file.write_all(&xxhash_rust::xxh3::xxh3_64(body).to_le_bytes())?;
    file.write_all(body)
}

pub(super) fn frames(mut bytes: &[u8]) -> io::Result<Vec<&[u8]>> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let len = u32(&mut bytes)? as usize;
        let checksum = u64(&mut bytes)?;
        if len > MAX_KEY + 32 || len > bytes.len() {
            return Err(invalid("small object metadata length"));
        }
        let (record, rest) = bytes.split_at(len);
        if xxhash_rust::xxh3::xxh3_64(record) != checksum {
            return Err(invalid("small object metadata checksum"));
        }
        out.push(record);
        bytes = rest;
    }
    Ok(out)
}
