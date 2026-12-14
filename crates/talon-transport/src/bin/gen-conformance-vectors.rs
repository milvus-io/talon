//! Generate wire-protocol conformance vectors (#311).
//!
//! Emits byte-exact encodings of known messages so a non-Rust client can assert
//! against the real implementation instead of against a prose description that
//! may have drifted from it.
//!
//! The vectors are **generated, never hand-written**: a test asserts the
//! committed file matches what the current code produces, so a change that
//! alters the wire fails that test with a visible diff. That is the point —
//! without it, adding a field to a `ControlMessage` variant would compile,
//! pass every Rust test, and silently break every other client.
//!
//! ```sh
//! cargo run -p talon-transport --bin talon-gen-conformance-vectors -- \
//!     crates/talon-transport/tests/conformance_vectors.json
//! ```

use talon_core::{Backend, BlockId, NodeId, ObjectId, Version};
use talon_transport::codec::{self, ControlMessage, ObjectEntry};
use talon_transport::data::{self, RangeRequest, VersionedRangeRequest};
use talon_transport::frame::{FrameHeader, MsgType};

/// One named vector: a message, the bytes it encodes to, and why it is here.
struct Vector {
    name: &'static str,
    note: &'static str,
    bytes: Vec<u8>,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn control(
    name: &'static str,
    note: &'static str,
    request_id: u32,
    msg: &ControlMessage,
) -> Vector {
    Vector {
        name,
        note,
        bytes: codec::encode(request_id, msg).expect("encode control message"),
    }
}

fn object(bucket: &str, path: &str) -> ObjectId {
    ObjectId::new(Backend::Azure, bucket, path)
}

fn vectors() -> Vec<Vector> {
    let mut result = vec![
        // --- Frame header on its own ---------------------------------------
        Vector {
            name: "frame_header.get_range",
            note: "16-byte header alone: magic 'TL', version 1, type GetRange, request id 7, length 42",
            bytes: FrameHeader::new(MsgType::GetRange, 7, 42).encode().to_vec(),
        },
        Vector {
            name: "frame_header.zero_length",
            note: "A zero-length payload is legal; decoders must not treat it as EOF",
            bytes: FrameHeader::new(MsgType::Ping, 0, 0).encode().to_vec(),
        },
        control(
            "control.membership_query", "Instance-aware membership request", 2,
            &ControlMessage::MembershipQuery {},
        ),
        control(
            "control.node_status_ack", "Accepted sole serving instance", 7,
            &ControlMessage::NodeStatusAck { accepted: true, serving: true, detail: None },
        ),
        control(
            "control.membership_list", "Persistent member and serving instance with zone affinity disabled", 7,
            &ControlMessage::MembershipList { view: talon_core::worker_membership::WorkerDiscovery {
                topology_token: 1, state_token: 2, valid_for_ms: 500,
                zone_affinity: false, client_zone: None,
                workers: vec![talon_core::worker_membership::DiscoveredWorker {
                    member: talon_core::worker_membership::WorkerMember { worker_id: "worker-a".into(), zone: None, retired: false },
                    state: talon_core::worker_membership::InstanceState::Serving { instance_id: "instance-a".into(), address: "10.0.0.1:7001".into() },
                }],
            }},
        ),
        // --- Control plane: the read path ----------------------------------
        control(
            "control.placement_lookup",
            "Client to coordinator: which workers hold this block",
            1,
            &ControlMessage::PlacementLookup {
                block: BlockId::new(
                    object("container", "path/to/object"),
                    268_435_456,
                    256 << 20,
                    Version::new("v1"),
                ),
                k: 1,
            },
        ),
        control(
            "control.placement_response",
            "Coordinator reply: ordered owners plus the epoch they were computed at",
            1,
            &ControlMessage::PlacementResponse {
                owners: vec![NodeId::new("worker-a"), NodeId::new("worker-b")],
                epoch: 42,
            },
        ),
        control(
            "control.placement_response.empty_owners",
            "No owners: an empty Vec is a u64 length prefix of zero, not an absent field",
            1,
            &ControlMessage::PlacementResponse {
                owners: vec![],
                epoch: 0,
            },
        ),


        control(
            "control.stat_object",
            "Backs getattr: object size and version",
            3,
            &ControlMessage::StatObject {
                object: object("container", "path/to/object"),
            },
        ),
        control(
            "control.object_stat.large_size",
            "A size above 2^32 - decoders that read u32 will silently truncate here",
            3,
            &ControlMessage::ObjectStat {
                size: 5_000_000_000,
                version: "0x8DABCDEF".into(),
            },
        ),
        control(
            "control.list_objects.empty_prefix",
            "An empty string is a u64 length prefix of zero followed by no bytes",
            4,
            &ControlMessage::ListObjects {
                prefix: String::new(),
            },
        ),
        control(
            "control.object_list.utf8",
            "Multi-byte UTF-8 in an object key: the length prefix counts bytes, not characters",
            4,
            &ControlMessage::ObjectList {
                entries: vec![
                    ObjectEntry {
                        path: "az/container/\u{6570}\u{636e}/\u{6587}\u{4ef6}.parquet".into(),
                        size: 1024,
                    },
                    ObjectEntry {
                        path: "az/container/empty".into(),
                        size: 0,
                    },
                ],
            },
        ),
        control(
            "control.mapping_revision_update",
            "Coordinator to worker: refresh the local namespace mapping fence",
            5,
            &ControlMessage::MappingRevisionUpdate {
                cluster_id: "cluster-a".into(),
                namespace: "s3/datasets/training".into(),
                revision: 7,
                coordinator_id: "coordinator-a".into(),
                coordinator_incarnation: "coordinator-incarnation-1".into(),
            },
        ),
        control(
            "control.mapping_revision_ack",
            "Worker to coordinator: acknowledge the actual held mapping revision",
            5,
            &ControlMessage::MappingRevisionAck {
                cluster_id: "cluster-a".into(),
                namespace: "s3/datasets/training".into(),
                revision: 7,
                worker_id: "worker-a".into(),
                worker_incarnation: "worker-incarnation-1".into(),
            },
        ),


        control(
            "control.load_block",
            "Prewarm the short final block on its primary owner",
            7,
            &ControlMessage::LoadBlock {
                block: BlockId::new(object("container", "path/to/object"), 16, 8, Version::new("v1")),
                len: 1,
            },
        ),
        control(
            "control.batch_load",
            "Two versioned load assignments in one request, followed by indexed assignment failures",
            8,
            &ControlMessage::BatchLoad { blocks: vec![
                talon_transport::LoadBlockRequest { block: BlockId::new(object("container", "a"), 0, 8, Version::new("v1")), len: 8 },
                talon_transport::LoadBlockRequest { block: BlockId::new(object("container", "b"), 8, 8, Version::new("v2")), len: 3 },
            ] },
        ),
        control(
            "control.batch_load_result",
            "The second assignment failed; all omitted assignments succeeded",
            8,
            &ControlMessage::BatchLoadResult { failures: vec![
                talon_transport::LoadBlockFailure::new(1, "origin unavailable".into()),
            ] },
        ),
        // --- Data plane -----------------------------------------------------
        Vector {
            name: "data.range_request",
            note: "Header plus a bincode RangeRequest body",
            bytes: data::encode_request(
                9,
                &RangeRequest {
                    object: object("container", "path/to/object"),
                    offset: 65536,
                    len: 4096,
                },
            )
            .expect("encode range request"),
        },
        Vector {
            name: "data.versioned_range_request",
            note: "Versioned request carrying the exact source version and total object length",
            bytes: data::encode_versioned_request(
                10,
                &VersionedRangeRequest {
                    request: RangeRequest {
                        object: object("container", "path/to/object"),
                        offset: 65536,
                        len: 4096,
                    },
                    version: Version::new("etag-v1"),
                    object_len: 100_000,
                },
            )
            .expect("encode versioned range request"),
        },
        Vector {
            name: "data.exact_range_request",
            note: "Exact read: unaligned offset and length identify one packed range",
            bytes: data::encode_exact_request(11, &VersionedRangeRequest {
                request: RangeRequest { object: object("container", "path/to/object"), offset: 65537, len: 4095 },
                version: Version::new("etag-v1"), object_len: 100_000,
            }).expect("encode exact range request"),
        },
        Vector {
            name: "data.exact_range_namespace_request",
            note: "Namespace-attributed exact read with the same version-pinned range layout",
            bytes: data::encode_exact_namespace_request(12, &data::NamespaceScopedVersionedRange {
                namespace: talon_core::NamespaceId::named("acme"),
                request: VersionedRangeRequest {
                    request: RangeRequest { object: object("container", "path/to/object"), offset: 65537, len: 4095 },
                    version: Version::new("etag-v1"), object_len: 100_000,
                },
            }).expect("encode exact namespace request"),
        },
        Vector {
            name: "data.response_header_ok",
            note: "Success response header; the raw payload bytes follow unwrapped so the worker can sendfile them",
            bytes: data::response_header_ok(9, 4096).to_vec(),
        },
        Vector {
            name: "data.error_response",
            note: "ERROR flag set; the body is a UTF-8 message, not a payload",
            bytes: data::encode_error(9, "worker is not ready"),
        },
    ];
    let parent = talon_telemetry::TraceContext::from_w3c(
        "00-11111111111111111111111111111111-2222222222222222-01",
        Some("vendor=value"),
    )
    .unwrap();
    let original = result
        .iter()
        .find(|v| v.name == "data.range_request")
        .unwrap()
        .bytes
        .clone();
    for (name, context) in [
        ("v2.range.context", Some(&parent)),
        ("v2.range.empty", None),
    ] {
        let mut bytes = original.clone();
        talon_transport::envelope::encode(&mut bytes, context, None).unwrap();
        result.push(Vector {
            name,
            note: "v2 envelope; original v1 business payload unchanged",
            bytes,
        });
    }
    result.push(Vector {
        name: "v2.response.raw",
        note: "v2 response has no metadata prefix",
        bytes: talon_transport::envelope::response_version(
            data::response_header_ok(9, 4096).to_vec(),
            2,
        ),
    });
    for (name, source) in [
        ("v3.range.namespace", "data.range_request"),
        ("v3.range.context_namespace", "v2.range.context"),
        ("v3.load.namespace", "control.load_block"),
    ] {
        let mut bytes = result
            .iter()
            .find(|v| v.name == source)
            .unwrap()
            .bytes
            .clone();
        talon_transport::envelope::encode_namespace(
            &mut bytes,
            &talon_core::NamespaceId::named("acme"),
        )
        .unwrap();
        result.push(Vector {
            name,
            note: "v3 requires namespace acme; original business payload unchanged",
            bytes,
        });
    }
    let broker = talon_core::BrokerConfig {
        origin: Some(talon_core::OriginOptions {
            endpoint: Some("storage.example".into()),
            region: Some("us-west-2".into()),
            ..Default::default()
        }),
        url: "http://broker.example/v1/credentials/assume-role".into(),
        request: serde_json::json!({"csp": "aws", "region": "us-east-1", "roleArn": "test-role"}),
    };
    for (name, source) in [
        ("v4.range.credential_broker", "data.range_request"),
        (
            "v4.range.context_namespace_credential_broker",
            "v3.range.context_namespace",
        ),
        ("v4.load.credential_broker", "control.load_block"),
    ] {
        let mut bytes = result
            .iter()
            .find(|v| v.name == source)
            .unwrap()
            .bytes
            .clone();
        talon_transport::envelope::encode_credential_broker(&mut bytes, &broker).unwrap();
        result.push(Vector {
            name,
            note: "v4 requires broker credentials; original business payload unchanged",
            bytes,
        });
    }
    result.push(Vector {
        name: "v4.response.raw",
        note: "v4 response has no metadata prefix",
        bytes: talon_transport::envelope::response_version(
            data::response_header_ok(9, 4096).to_vec(),
            4,
        ),
    });
    use talon_core::worker_membership::*;
    result.push(control(
        "control.membership_instances",
        "Client zone hint with an offline member and a serving incarnation",
        0,
        &ControlMessage::MembershipList {
            view: WorkerDiscovery {
                topology_token: 7,
                state_token: 9,
                valid_for_ms: 500,
                zone_affinity: true,
                client_zone: Some("z".into()),
                workers: vec![
                    DiscoveredWorker {
                        member: WorkerMember {
                            worker_id: "offline".into(),
                            zone: Some("z".into()),
                            retired: false,
                        },
                        state: InstanceState::Offline,
                    },
                    DiscoveredWorker {
                        member: WorkerMember {
                            worker_id: "online".into(),
                            zone: None,
                            retired: false,
                        },
                        state: InstanceState::Serving {
                            instance_id: "process-2".into(),
                            address: "127.0.0.1:7001".into(),
                        },
                    },
                ],
            },
        },
    ));
    result.push(control(
        "control.unavailable",
        "typed metadata failure",
        0,
        &ControlMessage::ControlFailure {
            code: talon_transport::DataErrorCode::Unavailable,
            message: "offline".into(),
        },
    ));
    for (current, legacy) in [
        ("control.membership_list", "control.membership_list_v6"),
        (
            "control.membership_instances",
            "control.membership_instances_v6",
        ),
    ] {
        let frame = &result
            .iter()
            .find(|vector| vector.name == current)
            .unwrap()
            .bytes;
        let (header, message) = codec::decode(frame).expect("decode current membership");
        result.push(Vector {
            name: legacy,
            note: "Released schema 6 membership layout without client zone hints",
            bytes: codec::encode_for_schema(header.request_id, &message, 6)
                .expect("encode schema 6 membership"),
        });
    }
    result
}

fn main() -> anyhow::Result<()> {
    let out = std::env::args().nth(1);
    let vectors = vectors();

    let mut s = String::new();
    s.push_str("{\n");
    s.push_str("  \"_comment\": \"Generated by talon-gen-conformance-vectors. Do not edit by hand; run `just gen-conformance-vectors`. A failing conformance test means the wire format changed.\",\n");
    s.push_str(&format!(
        "  \"control_schema_version\": {},\n",
        codec::CONTROL_SCHEMA_VERSION
    ));
    s.push_str(&format!(
        "  \"min_control_schema_version\": {},\n",
        codec::MIN_CONTROL_SCHEMA_VERSION
    ));
    s.push_str("  \"vectors\": [\n");
    for (i, vector) in vectors.iter().enumerate() {
        let comma = if i + 1 == vectors.len() { "" } else { "," };
        s.push_str(&format!(
            "    {{ \"name\": \"{}\", \"note\": \"{}\", \"hex\": \"{}\" }}{}\n",
            vector.name,
            vector.note,
            hex(&vector.bytes),
            comma
        ));
    }
    s.push_str("  ]\n}\n");

    match out {
        Some(path) => {
            std::fs::write(&path, &s)?;
            eprintln!("wrote {path} ({} vectors)", vectors.len());
        }
        None => print!("{s}"),
    }
    Ok(())
}
