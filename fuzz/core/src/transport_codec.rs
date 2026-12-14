//! L1 fuzz target for `talon-transport` wire framing, envelopes, control codec, and data plane.

use talon_transport::{
    codec, data, envelope, Flags, FrameHeader, MsgType, CONTROL_SCHEMA_VERSION, HEADER_LEN,
    MAX_CONTROL_PAYLOAD_LEN, MIN_CONTROL_SCHEMA_VERSION,
};

/// Upper bound on synthetic frame bodies constructed from untrusted fuzz input.
const MAX_FUZZ_FRAME_BYTES: usize = MAX_CONTROL_PAYLOAD_LEN as usize;

/// Exercise all `talon-transport` wire decoders and round-trip invariants.
pub fn fuzz(data_bytes: &[u8]) {
    if data_bytes.len() > MAX_FUZZ_FRAME_BYTES {
        return;
    }

    // 1. Direct raw decoding (header, envelope, control codec, data plane, error payloads).
    exercise_framed_buffer(data_bytes);
    let _ = data::decode_error_payload(data_bytes);
    if !data_bytes.starts_with(b"TLE1") {
        let mut typed = Vec::with_capacity(4 + data_bytes.len());
        typed.extend_from_slice(b"TLE1");
        typed.extend_from_slice(data_bytes);
        let _ = data::decode_error_payload(&typed);
    }

    // 2. Header-guided decoding so mutations reach TLV envelopes and bincode payloads directly.
    if data_bytes.len() >= 4 {
        let version = (data_bytes[0] % 4) + 1;
        let msg_tag = data_bytes[1] % 14;
        let flags = Flags(u16::from(data_bytes[2]));
        let request_id = u32::from(data_bytes[3]);
        let payload = &data_bytes[4..];
        if let Ok(msg_type) = MsgType::from_u8(msg_tag) {
            let header = FrameHeader {
                version,
                msg_type,
                flags,
                request_id,
                length: payload.len() as u32,
            };
            let mut framed = Vec::with_capacity(HEADER_LEN + payload.len());
            framed.extend_from_slice(&header.encode());
            framed.extend_from_slice(payload);
            exercise_framed_buffer(&framed);
        }
    }
}

fn exercise_framed_buffer(buf: &[u8]) {
    let Ok(header) = FrameHeader::decode(buf) else {
        return;
    };
    let reencoded = header.encode();
    let roundtrip = FrameHeader::decode(&reencoded).expect("valid FrameHeader must round-trip");
    assert_eq!(header, roundtrip);

    let payload = &buf[HEADER_LEN..];
    let _ = envelope::decode(&header, payload);

    match header.msg_type {
        MsgType::Control => {
            if let Ok((decoded_hdr, msg)) = codec::decode(buf) {
                assert_eq!(decoded_hdr, header);
                if header.version == 1 {
                    if let Ok(encoded) = codec::encode(decoded_hdr.request_id, &msg) {
                        let (_, back) =
                            codec::decode(&encoded).expect("re-encoded control message decodes");
                        assert_eq!(back, msg);
                    }
                }
            }
            let _ = codec::decode_request(buf);
            let _ = codec::decode_request_parts(&header, payload);
            let _ = codec::request_schema(&header, payload);
            let _ = codec::decode_reply_parts(&header, payload, CONTROL_SCHEMA_VERSION);
            let _ = codec::decode_reply_parts(&header, payload, MIN_CONTROL_SCHEMA_VERSION);
        }
        MsgType::GetRange => {
            if let Ok((decoded_hdr, req)) = data::decode_request(buf) {
                if decoded_hdr.version == 1 {
                    let encoded =
                        data::encode_request(decoded_hdr.request_id, &req).expect("re-encode");
                    assert_eq!(data::decode_request(&encoded).expect("re-decode").1, req);
                }
            }
            if header.flags.contains(Flags::ERROR) {
                let _ = data::decode_error_payload(payload);
            }
        }
        MsgType::GetRangeNamespace => {
            if let Ok((decoded_hdr, req)) = data::decode_namespace_request(buf) {
                if decoded_hdr.version == 1 {
                    let encoded = data::encode_namespace_request(decoded_hdr.request_id, &req)
                        .expect("re-encode");
                    assert_eq!(
                        data::decode_namespace_request(&encoded)
                            .expect("re-decode")
                            .1,
                        req
                    );
                }
            }
        }
        MsgType::GetVersionedRange => {
            if let Ok((decoded_hdr, req)) = data::decode_versioned_request(buf) {
                if decoded_hdr.version == 1 {
                    let encoded = data::encode_versioned_request(decoded_hdr.request_id, &req)
                        .expect("re-encode");
                    assert_eq!(
                        data::decode_versioned_request(&encoded)
                            .expect("re-decode")
                            .1,
                        req
                    );
                }
            }
        }
        MsgType::GetVersionedRangeNamespace => {
            if let Ok((decoded_hdr, req)) = data::decode_versioned_namespace_request(buf) {
                if decoded_hdr.version == 1 {
                    let encoded =
                        data::encode_versioned_namespace_request(decoded_hdr.request_id, &req)
                            .expect("re-encode");
                    assert_eq!(
                        data::decode_versioned_namespace_request(&encoded)
                            .expect("re-decode")
                            .1,
                        req
                    );
                }
            }
        }
        MsgType::GetExactRange => {
            if let Ok((decoded_hdr, req)) = data::decode_exact_request(buf) {
                if decoded_hdr.version == 1 {
                    let encoded = data::encode_exact_request(decoded_hdr.request_id, &req)
                        .expect("re-encode");
                    assert_eq!(
                        data::decode_exact_request(&encoded).expect("re-decode").1,
                        req
                    );
                }
            }
        }
        MsgType::GetExactRangeNamespace => {
            if let Ok((decoded_hdr, req)) = data::decode_exact_namespace_request(buf) {
                if decoded_hdr.version == 1 {
                    let encoded =
                        data::encode_exact_namespace_request(decoded_hdr.request_id, &req)
                            .expect("re-encode");
                    assert_eq!(
                        data::decode_exact_namespace_request(&encoded)
                            .expect("re-decode")
                            .1,
                        req
                    );
                }
            }
        }
        MsgType::GetCachedRange => {
            if let Ok((decoded_hdr, req)) = data::decode_cached_request(buf) {
                if decoded_hdr.version == 1 {
                    let encoded = data::encode_cached_request(decoded_hdr.request_id, &req)
                        .expect("re-encode");
                    assert_eq!(
                        data::decode_cached_request(&encoded).expect("re-decode").1,
                        req
                    );
                }
            }
        }
        MsgType::GetCachedRangeNamespace => {
            if let Ok((decoded_hdr, req)) = data::decode_cached_namespace_request(buf) {
                if decoded_hdr.version == 1 {
                    let encoded =
                        data::encode_cached_namespace_request(decoded_hdr.request_id, &req)
                            .expect("re-encode");
                    assert_eq!(
                        data::decode_cached_namespace_request(&encoded)
                            .expect("re-decode")
                            .1,
                        req
                    );
                }
            }
        }
        MsgType::Put => {
            if let Ok((decoded_hdr, req)) = data::decode_put_header(buf) {
                if decoded_hdr.version == 1 {
                    let encoded =
                        data::encode_put_header(decoded_hdr.request_id, &req).expect("re-encode");
                    assert_eq!(data::decode_put_header(&encoded).expect("re-decode").1, req);
                }
            }
        }
        MsgType::AdmitCachedBlock => {
            if let Ok((decoded_hdr, req)) = data::decode_cached_block_put_header(buf) {
                if decoded_hdr.version == 1 {
                    let encoded =
                        data::encode_cached_block_put_header(decoded_hdr.request_id, &req)
                            .expect("re-encode");
                    assert_eq!(
                        data::decode_cached_block_put_header(&encoded)
                            .expect("re-decode")
                            .1,
                        req
                    );
                }
            }
        }
        MsgType::Delete => {
            if let Ok((decoded_hdr, req)) = data::decode_delete(buf) {
                if decoded_hdr.version == 1 {
                    let encoded =
                        data::encode_delete(decoded_hdr.request_id, &req).expect("re-encode");
                    assert_eq!(data::decode_delete(&encoded).expect("re-decode").1, req);
                }
            }
        }
        MsgType::Get | MsgType::Ping => {}
    }
}
