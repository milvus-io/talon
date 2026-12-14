//! Deterministic generator for curated L1 fuzz seed corpora.
//!
//! Run with:
//! `cargo run --manifest-path fuzz/core/Cargo.toml --example generate_seeds`

use std::fs;
use std::path::Path;
use std::time::{Duration, UNIX_EPOCH};

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use talon_backend::azure_sharedkey::{authorization_header, rfc1123_date};
use talon_backend::sigv4::sign_request;
use talon_backend::{AmzDate, HttpRequest, Method, S3Credentials};
use talon_core::{Backend, BlockId, NamespaceId, ObjectId, Version};
use talon_journal::fuzz_encode_frame;
use talon_transport::{
    codec, data, envelope, CachedBlockPutRequest, ControlMessage, DataErrorCode, FrameHeader,
    MsgType, NamespaceScopedVersionedRange, RangeRequest, VersionedRangeRequest,
};
use xxhash_rust::xxh3::xxh3_64;

type HmacSha256 = Hmac<Sha256>;

fn write_seed(root: &Path, target: &str, name: &str, bytes: &[u8]) {
    let dir = root.join("corpus").join(target);
    fs::create_dir_all(&dir).expect("create corpus dir");
    fs::write(dir.join(name), bytes).expect("write seed file");
}

fn ensure_regression_dir(root: &Path, target: &str) {
    let dir = root.join("regressions").join(target);
    fs::create_dir_all(&dir).expect("create regressions dir");
    let keep = dir.join(".gitkeep");
    if !keep.exists() {
        fs::write(keep, b"").expect("write .gitkeep");
    }
}

fn push_len_prefixed(out: &mut Vec<u8>, frame: &[u8]) {
    out.extend_from_slice(&(frame.len() as u16).to_le_bytes());
    out.extend_from_slice(frame);
}

fn put_catalog_text(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn main() {
    let fuzz_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("fuzz/core parent is fuzz/");

    for &(target, _) in talon_fuzz_core::TARGETS {
        ensure_regression_dir(fuzz_root, target);
    }

    gen_transport_seeds(fuzz_root);
    gen_journal_seeds(fuzz_root);
    gen_worker_catalog_seeds(fuzz_root);
    gen_gateway_seeds(fuzz_root);
    gen_backend_http_ktls_seeds(fuzz_root);

    println!(
        "Generated curated seed corpora under {}",
        fuzz_root.display()
    );
}

fn gen_transport_seeds(root: &Path) {
    let target = "transport_codec";
    let obj = ObjectId::new(Backend::S3, "bucket", "dir/object.bin");
    let block = BlockId::new(obj.clone(), 0, 256 << 20, Version::new("etag-v1"));

    let msg1 = ControlMessage::PlacementLookup {
        block: block.clone(),
        k: 1,
    };
    write_seed(
        root,
        target,
        "01_control_placement_lookup.bin",
        &codec::encode(7, &msg1).unwrap(),
    );

    let msg2 = ControlMessage::MembershipList {
        view: talon_core::worker_membership::WorkerDiscovery::retained(&Default::default(), &[]),
    };
    write_seed(
        root,
        target,
        "02_control_membership_list_v7.bin",
        &codec::encode(9, &msg2).unwrap(),
    );

    let mut v3 = codec::encode(11, &ControlMessage::EpochBump { epoch: 42 }).unwrap();
    envelope::encode_namespace(&mut v3, &NamespaceId::named("tenant-a")).unwrap();
    write_seed(root, target, "03_control_v3_namespace_envelope.bin", &v3);

    let range_req = RangeRequest {
        object: obj.clone(),
        offset: 4096,
        len: 8192,
    };
    write_seed(
        root,
        target,
        "04_get_range_v1.bin",
        &data::encode_request(12, &range_req).unwrap(),
    );

    let scoped_exact = NamespaceScopedVersionedRange {
        namespace: NamespaceId::named("acme"),
        request: VersionedRangeRequest {
            request: range_req,
            version: Version::new("etag-v2"),
            object_len: 100_000,
        },
    };
    let mut exact_v2 = data::encode_exact_namespace_request(13, &scoped_exact).unwrap();
    envelope::encode(&mut exact_v2, None, None).unwrap();
    write_seed(root, target, "05_get_exact_namespace_v2.bin", &exact_v2);

    let admit = CachedBlockPutRequest {
        block,
        object_len: 4096,
        body_len: 4096,
    };
    write_seed(
        root,
        target,
        "06_admit_cached_block_header.bin",
        &data::encode_cached_block_put_header(14, &admit).unwrap(),
    );

    let typed_err = data::encode_typed_error(15, DataErrorCode::VersionMismatch, "stale etag");
    write_seed(root, target, "07_typed_error_frame.bin", &typed_err);

    let mut malformed = FrameHeader::new(MsgType::Control, 1, 0).encode().to_vec();
    malformed[12..16].copy_from_slice(&(u32::MAX).to_be_bytes());
    write_seed(
        root,
        target,
        "08_malformed_oversized_header.bin",
        &malformed,
    );
}

fn gen_journal_seeds(root: &Path) {
    let target = "journal_record";

    let mut single = Vec::new();
    fuzz_encode_frame(&mut single, 1, b"hello-journal").unwrap();
    write_seed(root, target, "01_single_valid_frame.bin", &single);

    let mut multi = Vec::new();
    fuzz_encode_frame(&mut multi, 1, b"record-one").unwrap();
    fuzz_encode_frame(&mut multi, 2, b"record-two-payload").unwrap();
    fuzz_encode_frame(&mut multi, 3, b"").unwrap();
    write_seed(root, target, "02_multi_frame_stream.bin", &multi);

    let torn = &multi[..multi.len() - 7];
    write_seed(root, target, "03_torn_tail_frame.bin", torn);

    let mut bad_crc = single.clone();
    *bad_crc.last_mut().unwrap() ^= 0x80;
    write_seed(root, target, "04_corrupt_checksum.bin", &bad_crc);

    // Valid CURRENT manifest: snapshot=1, lsn=3, bytes=0, records=0, pending=2, logs=[1,2], garbage=[]
    let mut current = b"TLNJCU01".to_vec();
    for field in [1u64, 3, 0, 0, 2, 2, 0, 1, 2] {
        current.extend_from_slice(&field.to_le_bytes());
    }
    let crc = xxh3_64(&current);
    current.extend_from_slice(&crc.to_le_bytes());
    write_seed(root, target, "05_valid_current_manifest.bin", &current);

    let mut mode0 = vec![0u8];
    mode0.push(4);
    mode0.extend_from_slice(b"rec1");
    mode0.push(6);
    mode0.extend_from_slice(b"rec-02");
    write_seed(root, target, "06_mode0_structured_stream.bin", &mode0);

    let mut mode1 = vec![1u8];
    mode1.extend_from_slice(&current[8..current.len() - 8]);
    write_seed(root, target, "07_mode1_signed_current.bin", &mode1);
}

fn gen_worker_catalog_seeds(root: &Path) {
    let target = "worker_catalog_page_access";

    // Binary PagedStore WAL record (tag 0x81, page_size=4096, path="paged")
    let mut bin_paged_store = vec![0x81u8];
    bin_paged_store.extend_from_slice(&4096u32.to_le_bytes());
    bin_paged_store.extend_from_slice(b"paged");
    write_seed(
        root,
        target,
        "01_binary_wal_paged_store.bin",
        &bin_paged_store,
    );

    // Binary Begin WAL record (tag 0x82) with Operation::Put { page: 0, len: 4096, checksum: Some(0x1234) }
    let mut bin_begin = vec![0x82u8];
    put_catalog_text(&mut bin_begin, "paged");
    bin_begin.push(0); // Backend::S3
    put_catalog_text(&mut bin_begin, "bucket");
    put_catalog_text(&mut bin_begin, "dir/file.bin");
    put_catalog_text(&mut bin_begin, "v1");
    bin_begin.extend_from_slice(&0u64.to_le_bytes()); // offset
    bin_begin.extend_from_slice(&16384u32.to_le_bytes()); // block_size
    bin_begin.push(4); // Put with checksum
    bin_begin.extend_from_slice(&0u32.to_le_bytes()); // page
    bin_begin.extend_from_slice(&4096u64.to_le_bytes()); // len
    bin_begin.extend_from_slice(&0x1234_5678_9abc_def0u64.to_le_bytes()); // checksum
    bin_begin.push(1); // flags: shard present, disk_id absent
    bin_begin.push(3); // shard = 3
    write_seed(root, target, "02_binary_wal_begin_checksum.bin", &bin_begin);

    // Binary Complete WAL record (tag 0x83, transaction=2, allocated=4096)
    let mut bin_complete = vec![0x83u8];
    bin_complete.extend_from_slice(&2u64.to_le_bytes());
    bin_complete.extend_from_slice(&4096u64.to_le_bytes());

    // Legacy JSON WAL Begin record
    let legacy_json_begin = br#"{"Begin":{"intent":{"store":"paged","block":{"object":{"backend":"S3","bucket":"bucket","object_path":"dir/file.bin"},"offset":0,"block_size":16384,"version":"v1"},"operation":{"Put":{"page":1,"len":8192,"checksum":null}},"shard":3}}}"#;
    write_seed(
        root,
        target,
        "03_legacy_json_wal_begin.json",
        legacy_json_begin,
    );

    // Mode 0: Binary snapshot (Header 0x90 + Rows 0x91 with checksum) + binary WAL Begin/Complete
    let mut bin_header = vec![0x90u8, 0]; // whole=false
    bin_header.extend_from_slice(&4096u32.to_le_bytes()); // page_size=4096
    bin_header.extend_from_slice(&1u64.to_le_bytes()); // blocks=1
    bin_header.extend_from_slice(&0u64.to_le_bytes()); // pending=0

    let mut bin_rows = vec![0x91u8];
    bin_rows.extend_from_slice(&1u16.to_le_bytes()); // count=1
    bin_rows.extend_from_slice(&1u16.to_le_bytes()); // prefixes=1
                                                     // dictionary[0]
    bin_rows.push(0); // Backend::S3
    put_catalog_text(&mut bin_rows, "bucket");
    put_catalog_text(&mut bin_rows, "dir/");
    // row[0]
    bin_rows.push(4); // flags: paged, non-continuation, has_checksums
    bin_rows.extend_from_slice(&0u16.to_le_bytes()); // prefix_id=0
    bin_rows.extend_from_slice(&0u64.to_le_bytes()); // offset=0
    bin_rows.extend_from_slice(&16384u32.to_le_bytes()); // block_size=16384
    let disk_id = (3u64 << 56) | 1u64;
    bin_rows.extend_from_slice(&disk_id.to_le_bytes()); // disk_id
    bin_rows.extend_from_slice(&8192u32.to_le_bytes()); // len
    put_catalog_text(&mut bin_rows, "file.bin"); // suffix
    put_catalog_text(&mut bin_rows, "v1"); // version
    bin_rows.extend_from_slice(&1u16.to_le_bytes()); // pages=1
    bin_rows.extend_from_slice(&0u32.to_le_bytes()); // page=0
    bin_rows.extend_from_slice(&4096u64.to_le_bytes()); // allocated=4096
    bin_rows.push(1); // checksum present
    bin_rows.extend_from_slice(&0xdead_beef_cafe_babeu64.to_le_bytes());

    let mut mode0_bin_recovery = vec![0u8, 2, 2]; // mode=0, 2 snapshot frames, 2 wal frames
    push_len_prefixed(&mut mode0_bin_recovery, &bin_header);
    push_len_prefixed(&mut mode0_bin_recovery, &bin_rows);
    push_len_prefixed(&mut mode0_bin_recovery, &bin_begin);
    push_len_prefixed(&mut mode0_bin_recovery, &bin_complete);
    write_seed(
        root,
        target,
        "04_binary_snapshot_and_wal_recovery.bin",
        &mode0_bin_recovery,
    );

    // Mode 0: Legacy JSON snapshot preserving DiskId + mixed binary WAL (paged-access-catalog-publication-boundaries)
    let json_store = br#"{"PagedStore":{"path":"paged","page_size":4096}}"#;
    let json_block = format!(
        r#"{{"Block":{{"store":"paged","block":{{"id":{{"object":{{"backend":"S3","bucket":"bucket","object_path":"dir/file.bin"}},"offset":0,"block_size":16384,"version":"v1"}},"disk_id":{disk_id},"len":8192,"pages":[[0,4096]]}}}}}}"#
    );
    let mut mode0_upgrade = vec![0u8, 2, 2];
    push_len_prefixed(&mut mode0_upgrade, json_store);
    push_len_prefixed(&mut mode0_upgrade, json_block.as_bytes());
    push_len_prefixed(&mut mode0_upgrade, &bin_begin);
    push_len_prefixed(&mut mode0_upgrade, &bin_complete);
    write_seed(
        root,
        target,
        "05_legacy_json_snapshot_mixed_binary_wal.bin",
        &mode0_upgrade,
    );

    // Mode 1: Page-access shard snapshot record + delta record (shard=7, page_size=4096, now=200)
    let shard: u8 = 7;
    let addr_raw: u64 = (u64::from(shard) << 56) | 42;
    let mut snap_rec = Vec::new();
    snap_rec.push(1); // Address::Catalog
    snap_rec.extend_from_slice(&addr_raw.to_le_bytes());
    snap_rec.push(1); // replace=true
    snap_rec.extend_from_slice(&2u32.to_le_bytes()); // count=2
    snap_rec.extend_from_slice(&0u32.to_le_bytes());
    snap_rec.extend_from_slice(&100u64.to_le_bytes());
    snap_rec.extend_from_slice(&1u32.to_le_bytes());
    snap_rec.extend_from_slice(&150u64.to_le_bytes());

    let mut delta_rec = Vec::new();
    delta_rec.push(1); // Address::Catalog
    delta_rec.extend_from_slice(&addr_raw.to_le_bytes());
    delta_rec.push(0); // replace=false
    delta_rec.extend_from_slice(&1u32.to_le_bytes()); // count=1
    delta_rec.extend_from_slice(&1u32.to_le_bytes());
    delta_rec.extend_from_slice(&250u64.to_le_bytes()); // future age > now=200

    // Pad snap_rec and delta_rec to equal length so `split = rest.len() / 2` aligns exactly.
    let mut mode1_shard = vec![1u8, shard, 0, 200, 0];
    while delta_rec.len() < snap_rec.len() {
        delta_rec.push(0);
    }
    mode1_shard.extend_from_slice(&snap_rec);
    mode1_shard.extend_from_slice(&delta_rec);
    write_seed(
        root,
        target,
        "06_page_access_shard_snapshot_delta.bin",
        &mode1_shard,
    );

    // Exaggerated binary snapshot header claiming u64::MAX blocks (OOM guard seed)
    let mut bad_header = vec![0x90u8, 1];
    bad_header.extend_from_slice(&4096u32.to_le_bytes());
    bad_header.extend_from_slice(&u64::MAX.to_le_bytes());
    bad_header.extend_from_slice(&u64::MAX.to_le_bytes());
    write_seed(
        root,
        target,
        "07_malformed_exaggerated_snapshot_header.bin",
        &bad_header,
    );
}

fn gen_gateway_seeds(root: &Path) {
    let target = "gateway_s3_azure";

    let valid_xml = concat!(
        "\u{feff}<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n",
        "<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n",
        "  <Object attr=\"a>b\"><Key>plain/key.bin</Key></Object>\n",
        "  <Object><Key>escaped/&amp;&lt;&gt;&quot;&apos;&#65;&#x42;</Key></Object>\n",
        "  <Quiet>true</Quiet>\n",
        "</Delete>"
    );
    write_seed(
        root,
        target,
        "01_s3_delete_objects_valid.xml",
        valid_xml.as_bytes(),
    );

    let malformed_xml =
        b"<Delete><Object><Key>&#+65;</Key><VersionId>v1</VersionId></Object></Delete>";
    write_seed(
        root,
        target,
        "02_s3_delete_objects_malformed.xml",
        malformed_xml,
    );

    // Valid SigV4 header-signed GET request matching FIXED_NOW_SECS (2026-08-09T12:00:00Z).
    let mut s3_out = HttpRequest::new(
        Method::Get,
        "https://example.com/bucket/path/obj.bin".into(),
        vec![
            ("range".into(), "bytes=0-1023".into()),
            (
                "x-talon-cache-mark".into(),
                "v=1; lookup=on; populate=off; fallback=origin".into(),
            ),
        ],
    );
    sign_request(
        &mut s3_out,
        &S3Credentials {
            access_key_id: "AKIDEXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
        },
        "us-east-1",
        "s3",
        &AmzDate {
            datetime: "20260809T120000Z".into(),
            date: "20260809".into(),
        },
    );
    let mut s3_seed = vec![0u8, 0, 1, 3]; // mode=0 (S3), GET, path_style=true, size=1MiB
    let mut s3_text = String::from("/bucket/path/obj.bin\n");
    for (k, v) in s3_out.headers {
        s3_text.push_str(&format!("{k}: {v}\n"));
    }
    s3_seed.extend_from_slice(s3_text.as_bytes());
    write_seed(root, target, "03_s3_sigv4_header_signed.txt", &s3_seed);

    let mut s3_presigned = vec![0u8, 0, 1, 2];
    s3_presigned.extend_from_slice(
        concat!(
            "/bucket/key?X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "&X-Amz-Credential=AKIDEXAMPLE%2F20260809%2Fus-east-1%2Fs3%2Faws4_request",
            "&X-Amz-Date=20260809T120000Z&X-Amz-Expires=300",
            "&X-Amz-SignedHeaders=host&X-Amz-Signature=",
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n",
            "host: example.com\n"
        )
        .as_bytes(),
    );
    write_seed(root, target, "04_s3_presigned_url_query.txt", &s3_presigned);

    // Valid Azure SharedKey GET request matching FIXED_NOW_SECS (2026-08-09T12:00:00Z).
    let fixed_now = UNIX_EPOCH + Duration::from_secs(1_786_276_800);
    let account = "devstoreaccount1";
    let key =
        "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
    let mut az_out = HttpRequest::new(
        Method::Get,
        format!("http://example.com/{account}/container/blob.bin"),
        vec![
            ("x-ms-date".into(), rfc1123_date(fixed_now)),
            ("x-ms-version".into(), "2021-12-02".into()),
            ("x-ms-range".into(), "bytes=0-511".into()),
            (
                "x-talon-cache-mark".into(),
                "v=1; lookup=on; populate=on; fallback=fail".into(),
            ),
        ],
    );
    let auth = authorization_header(&az_out, account, key).unwrap();
    az_out.headers.push(("authorization".into(), auth));
    let mut az_seed = vec![1u8, 0, 1, 2]; // mode=1 (Azure), GET, path_style=true, size=4096
    let mut az_text = format!("/{account}/container/blob.bin\n");
    for (k, v) in az_out.headers {
        az_text.push_str(&format!("{k}: {v}\n"));
    }
    az_seed.extend_from_slice(az_text.as_bytes());
    write_seed(root, target, "05_azure_sharedkey_signed.txt", &az_seed);

    // Valid Azure Service SAS GET request
    let string_to_sign = concat!(
        "r\n2026-08-09T11:55:00Z\n2026-08-09T12:05:00Z\n",
        "/blob/devstoreaccount1/container/blob.bin\n\n\nhttps,http\n2021-12-02\nb\n\n\n\n\n\n\n"
    );
    let decoded_key = BASE64.decode(key).unwrap();
    let mut mac = HmacSha256::new_from_slice(&decoded_key).unwrap();
    mac.update(string_to_sign.as_bytes());
    let sig = BASE64.encode(mac.finalize().into_bytes());
    let mut ser = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in [
        ("sp", "r"),
        ("st", "2026-08-09T11:55:00Z"),
        ("se", "2026-08-09T12:05:00Z"),
        ("spr", "https,http"),
        ("sv", "2021-12-02"),
        ("sr", "b"),
        ("sig", sig.as_str()),
    ] {
        ser.append_pair(k, v);
    }
    let sas_uri = format!(
        "/{account}/container/blob.bin?{}\nhost: example.com\n",
        ser.finish()
    );
    let mut sas_seed = vec![1u8, 0, 1, 2];
    sas_seed.extend_from_slice(sas_uri.as_bytes());
    write_seed(root, target, "06_azure_service_sas.txt", &sas_seed);

    // Mode 2: Valid aws-chunked upload with CRC32C trailer ("123456789" -> "4waSgw==")
    let mut chunked_ok = vec![2u8, 2, 3, 9, 0]; // mode=2, algo=Crc32c, split=3, declared=9
    chunked_ok.extend_from_slice(
        concat!(
            "4;chunk-signature=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\r\n",
            "1234\r\n",
            "5\r\n",
            "56789\r\n",
            "0\r\n",
            "x-amz-checksum-crc32c:4waSgw==\r\n\r\n"
        )
        .as_bytes(),
    );
    write_seed(root, target, "07_s3_aws_chunked_crc32c.bin", &chunked_ok);

    let mut chunked_bad = vec![2u8, 2, 2, 9, 0];
    chunked_bad.extend_from_slice(b"9\r\n123456789\r\n0\r\nx-amz-checksum-crc32c:AAAAAA==\r\n\r\n");
    write_seed(
        root,
        target,
        "08_s3_aws_chunked_bad_trailer.bin",
        &chunked_bad,
    );
}

fn gen_backend_http_ktls_seeds(root: &Path) {
    let target = "backend_http_ktls";

    // Mode 0: Raw 206 Partial Content with Content-Range + Content-Length
    let mut raw_206 = vec![0u8, 4, 0, 8, 0]; // mode=0, offset=4, page_size=4, requested_len=8
    raw_206.extend_from_slice(
        b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 4-11/16\r\nContent-Length: 8\r\n\r\nabcdefgh",
    );
    write_seed(root, target, "01_raw_http_206_content_length.bin", &raw_206);

    // Mode 0: Raw 200 OK chunked with extension + trailer
    let mut raw_chunked = vec![0u8, 0, 0, 11, 0]; // mode=0, offset=0, page_size=4, requested_len=11
    raw_chunked.extend_from_slice(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nX-Test: 1\r\n\r\n",
    );
    write_seed(
        root,
        target,
        "02_raw_http_200_chunked_trailers.bin",
        &raw_chunked,
    );

    // Mode 0: Raw malformed chunk delimiter
    let mut raw_bad = vec![0u8, 0, 0, 8, 0];
    raw_bad.extend_from_slice(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n8\r\nold-databad_delim",
    );
    write_seed(
        root,
        target,
        "03_raw_http_malformed_chunk_delimiter.bin",
        &raw_bad,
    );

    // Mode 1: Structured kTLS 206 chunked + aligned + trailer + sub-record fragments (1, 3, 7)
    let mut ktls_chunked = vec![
        1u8,           // mode=1
        1 | 2 | 4 | 8, // chunked | 206 | aligned | trailer
        3,             // offset = 3 * 17 = 51
        1,             // page_size = 64
        3,             // 3 fragment sizes
        0,
        2,
        3, // fragments: 1, 3, 7 bytes crossing delimiters & trailers
    ];
    ktls_chunked.extend((0u16..300).map(|i| (i % 251) as u8));
    write_seed(
        root,
        target,
        "04_structured_ktls_chunked_206.bin",
        &ktls_chunked,
    );

    // Mode 1: Structured kTLS 200 fixed body > 128 KiB (140 KiB) crossing 128 KiB receive window
    let mut ktls_fixed_big = vec![
        1u8, // mode=1
        4,   // fixed | 200 | aligned
        0,   // offset = 0
        3,   // page_size = 32 KiB
        3,   // 3 fragment sizes
        5, 6, 7, // 16 KiB, 60013, 128 KiB
    ];
    ktls_fixed_big.extend((0usize..140 * 1024).map(|i| (i % 251) as u8));
    write_seed(
        root,
        target,
        "05_structured_ktls_fixed_200_multi_window.bin",
        &ktls_fixed_big,
    );

    // Mode 1: Structured kTLS 206 chunked body > 128 KiB (145 KiB) with trailers + window boundary
    let mut ktls_chunked_big = vec![
        1u8,           // mode=1
        1 | 2 | 4 | 8, // chunked | 206 | aligned | trailer
        2,             // offset = 34
        3,             // page_size = 32 KiB
        4,             // 4 fragment sizes
        3,
        5,
        6,
        0, // 7, 16 KiB, 60013, 1
    ];
    ktls_chunked_big.extend((0usize..145 * 1024).map(|i| ((i * 7) % 251) as u8));
    write_seed(
        root,
        target,
        "06_structured_ktls_chunked_multi_window.bin",
        &ktls_chunked_big,
    );

    write_seed(
        root,
        target,
        "07_content_range_edge_cases.txt",
        b"bytes 0-99/*",
    );
}
