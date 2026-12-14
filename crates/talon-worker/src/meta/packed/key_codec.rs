use super::key::{SmallIdentity, SmallKey, SmallRef};
use crate::meta::block_key::{BlockRef, ObjectRef};
use crate::meta::unit::UnitKind;
use talon_core::Backend;

fn field(out: &mut Vec<u8>, bytes: &[u8]) {
    for &byte in bytes {
        if byte == 0 {
            out.extend_from_slice(&[0, 255]);
        } else {
            out.push(byte);
        }
    }
    out.extend_from_slice(&[0, 0]);
}

fn object_field<'a, 'b: 'a>(input: &mut &'b [u8], scratch: &'a mut Vec<u8>) -> &'a str {
    let end = input.iter().position(|&byte| byte == 0).unwrap();
    if input[end + 1] == 0 {
        let (field, rest) = input.split_at(end);
        *input = &rest[2..];
        return std::str::from_utf8(field).expect("encoded small-object UTF-8");
    }
    scratch.clear();
    while let Some((&b, tail)) = input.split_first() {
        *input = tail;
        if b == 0 {
            let tag = input[0];
            *input = &input[1..];
            if tag == 0 {
                break;
            }
        }
        scratch.push(b);
    }
    std::str::from_utf8(scratch).expect("encoded small-object UTF-8")
}

fn backend(tag: u8) -> Backend {
    Backend::from_tag(tag & 0x1f).expect("encoded small-object backend")
}

pub(super) fn object<'a>(
    mut input: &'a [u8],
    bucket: &'a mut Vec<u8>,
    path: &'a mut Vec<u8>,
) -> ObjectRef<'a> {
    let bucket = object_field(&mut input, bucket);
    let object_path = object_field(&mut input, path);
    ObjectRef {
        backend: backend(input[0]),
        bucket,
        object_path,
    }
}

pub(crate) fn encode(id: &dyn SmallIdentity) -> Vec<u8> {
    let id = id.view();
    let mut out = Vec::with_capacity(super::format::key_len(&id));
    field(&mut out, id.object.bucket.as_bytes());
    field(&mut out, id.object.object_path.as_bytes());
    let version = id.version.as_bytes();
    let hex = version.len() % 2 == 0
        && version
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b));
    let tag = id.object.backend as u8
        | if id.kind == UnitKind::ExactRange {
            0x80
        } else {
            0
        }
        | if id.offset != 0 { 0x40 } else { 0 }
        | if hex { 0x20 } else { 0 };
    out.push(tag);
    out.extend_from_slice(&id.block_size.to_le_bytes());
    if id.offset != 0 {
        out.extend_from_slice(&id.offset.to_le_bytes());
    }
    if hex {
        let digit = |b: u8| if b <= b'9' { b - b'0' } else { b - b'a' + 10 };
        for pair in version.chunks_exact(2) {
            out.push(digit(pair[0]) * 16 + digit(pair[1]));
        }
    } else {
        out.extend_from_slice(version);
    }
    out
}

/// Size of the WAL identity before the reversible packed encoding.
pub(super) fn logical_len(mut input: &[u8]) -> usize {
    let mut len = super::format::KEY_HEADER_LEN;
    for _ in 0..2 {
        loop {
            let end = input.iter().position(|&byte| byte == 0).unwrap();
            len += end;
            let escaped = input[end + 1] != 0;
            input = &input[end + 2..];
            if !escaped {
                break;
            }
            len += 1;
        }
    }
    let tag = input[0];
    let version = input.len() - 5 - if tag & 0x40 != 0 { 8 } else { 0 };
    len + if tag & 0x20 != 0 {
        version * 2
    } else {
        version
    }
}

pub(crate) fn validated<'a>(
    mut input: &'a [u8],
    scratch: &'a mut [Vec<u8>; 3],
) -> std::io::Result<SmallRef<'a>> {
    use super::format::{invalid, u32, u64, validate_key};

    fn string<'a>(input: &mut &'a [u8], scratch: &'a mut Vec<u8>) -> std::io::Result<&'a str> {
        scratch.clear();
        loop {
            let end = input
                .iter()
                .position(|&byte| byte == 0)
                .ok_or_else(|| invalid("unterminated packed key field"))?;
            let escaped = *input
                .get(end + 1)
                .ok_or_else(|| invalid("truncated packed key field"))?;
            let value = &input[..end];
            *input = &input[end + 2..];
            match escaped {
                0 if scratch.is_empty() => {
                    return std::str::from_utf8(value).map_err(|_| invalid("packed key UTF-8"))
                }
                0 => {
                    scratch.extend_from_slice(value);
                    return std::str::from_utf8(scratch).map_err(|_| invalid("packed key UTF-8"));
                }
                255 => {
                    scratch.extend_from_slice(value);
                    scratch.push(0);
                }
                _ => return Err(invalid("packed key escape")),
            }
        }
    }

    let [bucket, path, version] = scratch;
    let bucket = string(&mut input, bucket)?;
    let object_path = string(&mut input, path)?;
    let (&tag, rest) = input
        .split_first()
        .ok_or_else(|| invalid("packed key tag"))?;
    input = rest;
    let backend = Backend::from_tag(tag & 0x1f).ok_or_else(|| invalid("packed key backend"))?;
    let block_size = u32(&mut input)?;
    let offset = if tag & 0x40 != 0 {
        let offset = u64(&mut input)?;
        if offset == 0 {
            return Err(invalid("noncanonical packed key offset"));
        }
        offset
    } else {
        0
    };
    let version = if tag & 0x20 != 0 {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        version.clear();
        version.extend(
            input
                .iter()
                .flat_map(|&b| [HEX[usize::from(b >> 4)], HEX[usize::from(b & 15)]]),
        );
        version
    } else {
        if input.len() % 2 == 0
            && input
                .iter()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
        {
            return Err(invalid("noncanonical packed key version"));
        }
        input
    };
    let key = SmallRef {
        kind: if tag & 0x80 != 0 {
            UnitKind::ExactRange
        } else {
            UnitKind::Whole
        },
        block: BlockRef {
            object: ObjectRef {
                backend,
                bucket,
                object_path,
            },
            offset,
            block_size,
            version: std::str::from_utf8(version).map_err(|_| invalid("packed key UTF-8"))?,
        },
    };
    validate_key(&key)?;
    Ok(key)
}

pub(super) fn decode(input: &[u8]) -> SmallKey {
    let mut scratch = Default::default();
    let key = validated(input, &mut scratch).expect("encoded small-object key");
    SmallKey::new(&key)
}

#[cfg(feature = "fuzzing")]
pub fn fuzz_packed_key_roundtrip(
    backend: Backend,
    bucket: &str,
    object_path: &str,
    offset: u64,
    block_size: u32,
    version: &str,
    exact_range: bool,
) {
    let key = SmallRef {
        kind: if exact_range {
            UnitKind::ExactRange
        } else {
            UnitKind::Whole
        },
        block: BlockRef {
            object: ObjectRef {
                backend,
                bucket,
                object_path,
            },
            offset,
            block_size,
            version,
        },
    };
    if super::format::validate_key(&key).is_err() {
        return;
    }
    let encoded = encode(&key);
    let mut scratch = Default::default();
    let decoded = validated(&encoded, &mut scratch).expect("encoded packed key must validate");
    assert_eq!(decoded, key);
    assert_eq!(decode(&encoded).view(), key);
    assert_eq!(logical_len(&encoded), super::format::key_len(&key));
    let mut b_buf = Vec::new();
    let mut p_buf = Vec::new();
    assert_eq!(object(&encoded, &mut b_buf, &mut p_buf), key.block.object);
}

#[cfg(feature = "fuzzing")]
pub fn fuzz_packed_key_decode_raw(bytes: &[u8]) {
    let mut scratch = Default::default();
    if let Ok(decoded) = validated(bytes, &mut scratch) {
        let reencoded = encode(&decoded);
        assert_eq!(
            reencoded.as_slice(),
            bytes,
            "canonical validated packed key must round-trip byte-identically"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::super::format;
    use super::*;

    #[test]
    fn round_trip_preserves_every_identity_field() {
        for backend in [
            Backend::S3,
            Backend::Gcs,
            Backend::Azure,
            Backend::Ali,
            Backend::Tc,
        ] {
            for path in [
                "",
                "a\0b",
                "路径/é/001234/9",
                "0000000000000000000000000000000000000000",
            ] {
                for version in ["", "00abcdef", "00ABcdef", "odd", "版本\0"] {
                    let key = BlockRef {
                        object: ObjectRef {
                            backend,
                            bucket: "桶\0",
                            object_path: path,
                        },
                        offset: u64::MAX,
                        block_size: u32::MAX,
                        version,
                    };
                    for kind in [UnitKind::Whole, UnitKind::ExactRange] {
                        let key = SmallRef { block: key, kind };
                        let encoded = encode(&key);
                        assert_eq!(decode(&encoded).view(), key);
                        assert_eq!(validated(&encoded, &mut Default::default()).unwrap(), key);
                        assert_eq!(logical_len(&encoded), format::key_len(&key));
                        let mut bucket = Vec::new();
                        let mut object_path = Vec::new();
                        assert_eq!(
                            object(&encoded, &mut bucket, &mut object_path),
                            key.block.object
                        );
                        let persisted = format::key(&key).unwrap();
                        assert_eq!(format::view(&persisted).unwrap(), key);
                    }
                }
            }
        }
    }
}
