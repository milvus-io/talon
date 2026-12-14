//! Deterministic generator for curated L1 and L2 fuzz seed corpora.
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
    gen_paged_store_lifecycle_seeds(fuzz_root);
    gen_small_store_stateful_seeds(fuzz_root);
    gen_index_access_meta_packed_seeds(fuzz_root);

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

fn push_enum_tag(out: &mut Vec<u8>, index: u64, count: u64) {
    // Exact inverse of derive_arbitrary's `(u64::from(u32::arbitrary(u)?) * count) >> 32`.
    let raw = (index << 32).div_ceil(count) as u32;
    assert_eq!((u64::from(raw) * count) >> 32, index);
    out.extend_from_slice(&raw.to_le_bytes());
}

fn push_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn push_bool(out: &mut Vec<u8>, v: bool) {
    out.push(u8::from(v));
}

fn push_opt_u8(out: &mut Vec<u8>, v: Option<u8>) {
    match v {
        None => out.push(0),
        Some(x) => {
            out.push(1);
            out.push(x);
        }
    }
}

fn write_regression(root: &Path, target: &str, name: &str, bytes: &[u8]) {
    let dir = root.join("regressions").join(target);
    fs::create_dir_all(&dir).expect("create target regressions dir");
    fs::write(dir.join(name), bytes).expect("write regression file");
}

// --- Deliberate arbitrary encoders for L2 paged_store_lifecycle (9 variants) ---
const PAGED_VARIANTS: u64 = 9;
fn paged_put(out: &mut Vec<u8>, block: u8, page: u8, seed: u8, cksum: bool, adv: u16) {
    push_enum_tag(out, 0, PAGED_VARIANTS);
    out.extend_from_slice(&[block, page, seed, u8::from(cksum)]);
    push_u16(out, adv);
}
fn paged_read(out: &mut Vec<u8>, block: u8, page: u8, touch: bool, adv: u16) {
    push_enum_tag(out, 1, PAGED_VARIANTS);
    out.extend_from_slice(&[block, page, u8::from(touch)]);
    push_u16(out, adv);
}
#[allow(clippy::too_many_arguments)]
fn paged_evict_tti(
    out: &mut Vec<u8>,
    adv: u16,
    tti: u16,
    max_del: u8,
    pin_blk: u8,
    pin_pg: u8,
    pin_en: bool,
    abort_first: bool,
) {
    push_enum_tag(out, 2, PAGED_VARIANTS);
    push_u16(out, adv);
    push_u16(out, tti);
    out.extend_from_slice(&[
        max_del,
        pin_blk,
        pin_pg,
        u8::from(pin_en),
        u8::from(abort_first),
    ]);
}
fn paged_del_page(out: &mut Vec<u8>, block: u8, page: u8) {
    push_enum_tag(out, 3, PAGED_VARIANTS);
    out.extend_from_slice(&[block, page]);
}
fn paged_del_block(out: &mut Vec<u8>, block: u8) {
    push_enum_tag(out, 4, PAGED_VARIANTS);
    out.push(block);
}
fn paged_ckpt_catalog(out: &mut Vec<u8>) {
    push_enum_tag(out, 5, PAGED_VARIANTS);
}
fn paged_ckpt_access(
    out: &mut Vec<u8>,
    block: u8,
    force_full: bool,
    commit: bool,
    touch_during_sync: bool,
) {
    push_enum_tag(out, 6, PAGED_VARIANTS);
    out.extend_from_slice(&[
        block,
        u8::from(force_full),
        u8::from(commit),
        u8::from(touch_during_sync),
    ]);
}
fn paged_corrupt(out: &mut Vec<u8>, block: u8, target_log: bool, truncate_to: u16) {
    push_enum_tag(out, 7, PAGED_VARIANTS);
    out.extend_from_slice(&[block, u8::from(target_log)]);
    push_u16(out, truncate_to);
}
fn paged_restart(out: &mut Vec<u8>, consecutive: bool, adv: u16) {
    push_enum_tag(out, 8, PAGED_VARIANTS);
    out.push(u8::from(consecutive));
    push_u16(out, adv);
}

fn gen_paged_store_lifecycle_seeds(root: &Path) {
    let target = "paged_store_lifecycle";

    // Seed 1: Committed checkpoint + unsynced later touch + another dirty shard + 2 consecutive restarts.
    let mut s1 = vec![0]; // 16-byte pages
    paged_put(&mut s1, 0, 0, 11, true, 10);
    paged_put(&mut s1, 0, 1, 12, false, 15);
    paged_put(&mut s1, 1, 0, 21, true, 20); // distinct shard left dirty (unsynced)
    paged_ckpt_access(&mut s1, 0, true, true, false); // commit shard of block 0
    paged_read(&mut s1, 0, 0, true, 50); // unsynced later touch on block 0
    paged_ckpt_catalog(&mut s1);
    paged_restart(&mut s1, true, 25); // TWO consecutive restarts!
    paged_read(&mut s1, 0, 0, true, 10);
    paged_read(&mut s1, 1, 0, false, 5);
    write_seed(root, target, "01_put_read_checkpoint_restart_16b.bin", &s1);

    // Seed 2: Checksummed puts, read-guard pinning, claim abort retry, and TTI eviction (64B pages).
    let mut s2 = vec![1]; // 64-byte pages
    paged_put(&mut s2, 0, 0, 1, true, 5);
    paged_put(&mut s2, 0, 1, 2, true, 5);
    paged_put(&mut s2, 2, 0, 3, true, 5);
    paged_read(&mut s2, 0, 0, true, 10);
    paged_evict_tti(&mut s2, 500, 100, 4, 0, 0, true, true);
    paged_evict_tti(&mut s2, 500, 100, 4, 0, 0, false, false);
    paged_restart(&mut s2, false, 20);
    write_seed(
        root,
        target,
        "02_checksummed_puts_and_tti_evict_64b.bin",
        &s2,
    );

    // Seed 3: Uncommitted checkpoint retry preservation, concurrent touch during sync,
    // and modeled shard corruption + restart recovery (256B pages).
    let mut s3 = vec![2]; // 256-byte pages
    paged_put(&mut s3, 0, 0, 31, true, 10);
    paged_put(&mut s3, 3, 0, 32, true, 10);
    paged_ckpt_access(&mut s3, 0, false, false, false); // drop before sync -> stays dirty
    paged_ckpt_access(&mut s3, 0, true, true, true); // commit with concurrent touch -> stays dirty
    paged_ckpt_access(&mut s3, 3, true, true, false); // clean commit shard 3
    paged_corrupt(&mut s3, 3, false, 8); // corrupt shard 3 snapshot on disk
    paged_restart(&mut s3, false, 30); // shard 0 preserves synced age; shard 3 allows advisory loss
    paged_ckpt_access(&mut s3, 3, true, true, false); // full rebuild repairs shard 3
    paged_restart(&mut s3, false, 15);
    write_seed(
        root,
        target,
        "03_access_shard_retry_and_corrupt_256b.bin",
        &s3,
    );

    // Seed 4: 4 KiB pages, multi-shard checkpoint + delta + consecutive restarts.
    let mut s4 = vec![3]; // 4096-byte pages
    paged_put(&mut s4, 0, 0, 41, true, 10);
    paged_put(&mut s4, 1, 0, 42, false, 10);
    paged_ckpt_access(&mut s4, 0, true, true, false);
    paged_read(&mut s4, 0, 0, true, 40);
    let offset_before_delta = s4.len();
    paged_ckpt_access(&mut s4, 0, false, true, false); // delta append
    let offset_before_restart = s4.len();
    paged_restart(&mut s4, true, 20);
    write_seed(root, target, "04_consecutive_restarts_4k_pages.bin", &s4);

    // Regression 1: torn delta log prefix before restart (`CorruptAccessShard(0, true, 21)` at offset 46).
    let mut reg_torn_prefix = s4[..offset_before_restart].to_vec();
    paged_corrupt(&mut reg_torn_prefix, 0, true, 21);
    reg_torn_prefix.extend_from_slice(&s4[offset_before_restart..]);
    write_regression(
        root,
        target,
        "torn_delta_prefix_recovery.bin",
        &reg_torn_prefix,
    );

    // Regression 2: log corruption before delta checkpoint (`CorruptAccessShard(0, true, 0)` at offset 38).
    let mut reg_corrupt_before_delta = s4[..offset_before_delta].to_vec();
    paged_corrupt(&mut reg_corrupt_before_delta, 0, true, 0);
    reg_corrupt_before_delta.extend_from_slice(&s4[offset_before_delta..]);
    write_regression(
        root,
        target,
        "corrupt_log_before_delta_checkpoint.bin",
        &reg_corrupt_before_delta,
    );

    // Seed 5: DeletePage, DeleteBlock, repopulate with new DiskId, checkpoint & restart.
    let mut s5 = vec![1]; // 64-byte pages
    paged_put(&mut s5, 2, 0, 51, true, 10);
    paged_put(&mut s5, 2, 1, 52, true, 10);
    paged_ckpt_access(&mut s5, 2, true, true, false);
    paged_del_page(&mut s5, 2, 0);
    paged_ckpt_access(&mut s5, 2, false, true, false);
    paged_del_block(&mut s5, 2);
    paged_put(&mut s5, 2, 0, 99, true, 50);
    paged_ckpt_access(&mut s5, 2, true, true, false);
    paged_restart(&mut s5, false, 10);
    write_seed(root, target, "05_delete_block_and_repopulate.bin", &s5);
}

// --- Deliberate arbitrary encoders for L2 small_store_stateful (8 variants) ---
const SMALL_VARIANTS: u64 = 8;
fn small_put(out: &mut Vec<u8>, key: u8, len: u16, seed: u8) {
    push_enum_tag(out, 0, SMALL_VARIANTS);
    out.push(key);
    push_u16(out, len);
    out.push(seed);
}
fn small_read(out: &mut Vec<u8>, key: u8, start: u16, len: u16) {
    push_enum_tag(out, 1, SMALL_VARIANTS);
    out.push(key);
    push_u16(out, start);
    push_u16(out, len);
}
fn small_del(out: &mut Vec<u8>, key: u8) {
    push_enum_tag(out, 2, SMALL_VARIANTS);
    out.push(key);
}
fn small_del_readmit(out: &mut Vec<u8>, key: u8, len: u16, seed: u8) {
    push_enum_tag(out, 3, SMALL_VARIANTS);
    out.push(key);
    push_u16(out, len);
    out.push(seed);
}
fn small_pin(out: &mut Vec<u8>, key: u8, pin: bool) {
    push_enum_tag(out, 4, SMALL_VARIANTS);
    out.extend_from_slice(&[key, u8::from(pin)]);
}
fn small_evict(out: &mut Vec<u8>, budget_kb: u8) {
    push_enum_tag(out, 5, SMALL_VARIANTS);
    out.push(budget_kb);
}
fn small_maintain(out: &mut Vec<u8>, checkpoint: bool) {
    push_enum_tag(out, 6, SMALL_VARIANTS);
    out.push(u8::from(checkpoint));
}
fn small_restart(out: &mut Vec<u8>, clean: bool) {
    push_enum_tag(out, 7, SMALL_VARIANTS);
    out.push(u8::from(clean));
}

fn gen_small_store_stateful_seeds(root: &Path) {
    let target = "small_store_stateful";

    // Seed 1: Put (Whole + ExactRange), conflict check, range read, maintain, clean restart.
    let mut s1 = vec![0]; // track_clock = false
    small_put(&mut s1, 0, 4096, 1);
    small_put(&mut s1, 0, 4096, 2); // conflicting immutable overwrite -> must be rejected
    small_put(&mut s1, 6, 512, 3); // ExactRange
    small_read(&mut s1, 0, 128, 512);
    small_read(&mut s1, 6, 64, 128);
    small_maintain(&mut s1, true);
    small_restart(&mut s1, true);
    small_read(&mut s1, 0, 0, 256);
    write_seed(root, target, "01_put_read_range_audit_compact.bin", &s1);

    // Seed 2: Clock-tracked pins, eviction budget, maintain, clean restart.
    let mut s2 = vec![1]; // track_clock = true
    for k in 0u8..6 {
        small_put(&mut s2, k, 5000, k + 10);
    }
    small_pin(&mut s2, 0, true);
    small_evict(&mut s2, 8);
    small_pin(&mut s2, 0, false);
    small_maintain(&mut s2, true);
    small_restart(&mut s2, true);
    write_seed(root, target, "02_clock_tracked_evict_and_restart.bin", &s2);

    // Seed 3: Guaranteed segment rollover (> 77,824 bytes written across 16 x 6,000B = 96,000B)
    // via Whole puts + DeleteAndReadmit, followed by maintain + clean restart!
    let mut s3 = vec![0]; // track_clock = false
    for k in 0u8..6 {
        small_put(&mut s3, k, 6000, k + 1);
    }
    for round in 0u8..2 {
        for k in 0u8..5 {
            small_del_readmit(&mut s3, k, 6000, 30 + round * 10 + k);
        }
    }
    small_maintain(&mut s3, true);
    small_restart(&mut s3, true);
    small_read(&mut s3, 0, 512, 1024);
    small_read(&mut s3, 5, 1024, 2048);
    write_seed(root, target, "03_delete_readmit_and_rollover.bin", &s3);

    // Seed 4: Unsealed crash reopen + clean reopen + clock tracking.
    let mut s4 = vec![1]; // track_clock = true
    small_put(&mut s4, 0, 4096, 11);
    small_put(&mut s4, 1, 4096, 12);
    small_maintain(&mut s4, true); // durable
    small_put(&mut s4, 2, 4096, 13); // unsealed
    small_put(&mut s4, 7, 512, 14); // unsealed ExactRange
    small_restart(&mut s4, false); // crash reopen
    small_del(&mut s4, 0);
    small_put(&mut s4, 3, 2048, 15);
    small_restart(&mut s4, true); // clean reopen
    write_seed(root, target, "04_unsealed_crash_and_clean_reopen.bin", &s4);

    // Seed 5: Pin budget, ExactRange + Whole mix, maintain without checkpoint, and restart.
    let mut s5 = vec![0];
    small_put(&mut s5, 0, 3072, 21);
    small_put(&mut s5, 1, 3072, 22);
    small_put(&mut s5, 6, 512, 23);
    small_put(&mut s5, 8, 512, 24);
    small_pin(&mut s5, 6, true);
    small_evict(&mut s5, 2);
    small_maintain(&mut s5, false);
    small_pin(&mut s5, 6, false);
    small_restart(&mut s5, true);
    write_seed(root, target, "05_pin_budget_and_maintain.bin", &s5);
}

// --- Deliberate arbitrary encoders for L2 index_access_meta_packed ---
const INDEX_VARIANTS: u64 = 10;
fn idx_commit_whole(out: &mut Vec<u8>, key: u8, ver: u8, len_kb: u8, alloc_kb: u8) {
    push_enum_tag(out, 0, INDEX_VARIANTS);
    out.extend_from_slice(&[key, ver, len_kb, alloc_kb]);
}
fn idx_init_paged(out: &mut Vec<u8>, key: u8, ver: u8, page_size_idx: u8) {
    push_enum_tag(out, 1, INDEX_VARIANTS);
    out.extend_from_slice(&[key, ver, page_size_idx]);
}
fn idx_mark_page(out: &mut Vec<u8>, key: u8, ver: u8, page: u8, alloc_kb: u8) {
    push_enum_tag(out, 2, INDEX_VARIANTS);
    out.extend_from_slice(&[key, ver, page, alloc_kb]);
}
fn idx_clear_page(out: &mut Vec<u8>, key: u8, ver: u8, page: u8) {
    push_enum_tag(out, 3, INDEX_VARIANTS);
    out.extend_from_slice(&[key, ver, page]);
}
fn idx_remove_block(out: &mut Vec<u8>, key: u8, ver: u8) {
    push_enum_tag(out, 4, INDEX_VARIANTS);
    out.extend_from_slice(&[key, ver]);
}
fn idx_presence(out: &mut Vec<u8>, key: u8, ver: u8, start: u8, end: u8) {
    push_enum_tag(out, 5, INDEX_VARIANTS);
    out.extend_from_slice(&[key, ver, start, end]);
}
fn idx_pin(out: &mut Vec<u8>, key: u8, ver: u8, page_opt: Option<u8>, pin: bool) {
    push_enum_tag(out, 7, INDEX_VARIANTS);
    out.extend_from_slice(&[key, ver]);
    push_opt_u8(out, page_opt);
    push_bool(out, pin);
}
fn idx_evict_to_fit(out: &mut Vec<u8>, cap_kb: u8) {
    push_enum_tag(out, 8, INDEX_VARIANTS);
    out.push(cap_kb);
}
fn idx_evict_superseded(out: &mut Vec<u8>, key: u8, keep_ver: u8) {
    push_enum_tag(out, 9, INDEX_VARIANTS);
    out.extend_from_slice(&[key, keep_ver]);
}

const PACKED_VARIANTS: u64 = 9;
fn packed_insert(
    out: &mut Vec<u8>,
    key: u8,
    len_sel: u8,
    legacy_cksum: bool,
    use_stage: bool,
    wide_jump: bool,
) {
    push_enum_tag(out, 0, PACKED_VARIANTS);
    out.extend_from_slice(&[
        key,
        len_sel,
        u8::from(legacy_cksum),
        u8::from(use_stage),
        u8::from(wide_jump),
    ]);
}
fn packed_lookup(out: &mut Vec<u8>, key: u8) {
    push_enum_tag(out, 1, PACKED_VARIANTS);
    out.push(key);
}
fn packed_touch(out: &mut Vec<u8>, key: u8) {
    push_enum_tag(out, 2, PACKED_VARIANTS);
    out.push(key);
}
fn packed_remove(out: &mut Vec<u8>, key: u8) {
    push_enum_tag(out, 3, PACKED_VARIANTS);
    out.push(key);
}
fn packed_flush(out: &mut Vec<u8>, seg_idx: u8, invalid_mid: bool) {
    push_enum_tag(out, 4, PACKED_VARIANTS);
    out.extend_from_slice(&[seg_idx, u8::from(invalid_mid)]);
}
fn packed_seal(out: &mut Vec<u8>, seg_idx: u8) {
    push_enum_tag(out, 5, PACKED_VARIANTS);
    out.push(seg_idx);
}
fn packed_relocate(out: &mut Vec<u8>, seg_idx: u8) {
    push_enum_tag(out, 6, PACKED_VARIANTS);
    out.push(seg_idx);
}
fn packed_compact_evict(out: &mut Vec<u8>, budget_kb: u8, limit: u8) {
    push_enum_tag(out, 7, PACKED_VARIANTS);
    out.extend_from_slice(&[budget_kb, limit]);
}
fn packed_recover(out: &mut Vec<u8>) {
    push_enum_tag(out, 8, PACKED_VARIANTS);
}

fn build_index_packed_input(
    compact_lru: bool,
    compact_packed: bool,
    raw_key: &[u8],
    idx_ops: &[u8],
    packed_ops: &[u8],
) -> Vec<u8> {
    assert!(raw_key.len() <= 255);
    let mut out = Vec::new();
    out.push(u8::from(compact_lru));
    out.push(u8::from(compact_packed));
    out.push(raw_key.len() as u8);
    out.extend_from_slice(raw_key);
    // 4 KeyCodecSamples (each 17 bytes: 4 u8 + u64 + u32 + bool).
    for i in 0u8..4 {
        out.extend_from_slice(&[i, i, i, i]);
        out.extend_from_slice(&(u64::from(i) * 4096).to_le_bytes());
        out.extend_from_slice(&(4096u32 * u32::from(i + 1)).to_le_bytes());
        out.push(i & 1);
    }
    // `index_access_meta_packed::fuzz` splits remaining bytes at `remaining.len() / 2`.
    // Balance both halves to the exact same byte length using no-op CheckPresence (8B) and
    // Lookup (5B) ops (gcd(8, 5) == 1 guarantees exact equality with zero stray trailing bytes).
    let mut left = idx_ops.to_vec();
    let mut right = packed_ops.to_vec();
    while left.len() != right.len() {
        if left.len() < right.len() {
            idx_presence(&mut left, 0, 0, 0, 0);
        } else {
            packed_lookup(&mut right, 0);
        }
    }
    out.extend_from_slice(&left);
    out.extend_from_slice(&right);
    out
}

fn gen_index_access_meta_packed_seeds(root: &Path) {
    let target = "index_access_meta_packed";

    // Seed 1: Legacy LRU + duplicate MarkPage replacement + packed relocate & recover.
    let mut idx1 = Vec::new();
    idx_init_paged(&mut idx1, 0, 0, 0);
    idx_mark_page(&mut idx1, 0, 0, 0, 1);
    idx_pin(&mut idx1, 0, 0, Some(0), true);
    idx_mark_page(&mut idx1, 0, 0, 0, 4); // duplicate MarkPage replacement while pinned!
    idx_presence(&mut idx1, 0, 0, 0, 1);
    idx_pin(&mut idx1, 0, 0, Some(0), false);
    idx_commit_whole(&mut idx1, 1, 0, 8, 8);
    idx_evict_to_fit(&mut idx1, 4);

    let mut pk1 = Vec::new();
    packed_insert(&mut pk1, 0, 1, false, false, false);
    packed_insert(&mut pk1, 1, 2, false, true, false);
    packed_insert(&mut pk1, 8, 0, false, false, false); // ExactRange
    packed_flush(&mut pk1, 0, true); // mid-record flush must be rejected
    packed_flush(&mut pk1, 0, false);
    packed_seal(&mut pk1, 0);
    packed_remove(&mut pk1, 0);
    packed_relocate(&mut pk1, 0);
    packed_recover(&mut pk1);
    write_seed(
        root,
        target,
        "01_legacy_lru_and_packed_relocate.bin",
        &build_index_packed_input(false, false, b"\x00bucket\x00key\x00v1", &idx1, &pk1),
    );

    // Seed 2: Compact LRU + duplicate MarkPage replacement + compact packed evict.
    let mut idx2 = Vec::new();
    idx_init_paged(&mut idx2, 0, 0, 1);
    idx_mark_page(&mut idx2, 0, 0, 0, 2);
    idx_pin(&mut idx2, 0, 0, Some(0), true);
    idx_mark_page(&mut idx2, 0, 0, 0, 6); // duplicate MarkPage replacement in compact LRU!
    idx_mark_page(&mut idx2, 0, 0, 1, 3);
    idx_evict_to_fit(&mut idx2, 6); // pinned page 0 survives, unpinned page 1 evicted
    idx_pin(&mut idx2, 0, 0, Some(0), false);
    idx_clear_page(&mut idx2, 0, 0, 0);

    let mut pk2 = Vec::new();
    for k in 0u8..5 {
        packed_insert(&mut pk2, k, 2, false, k % 2 == 0, false);
    }
    packed_touch(&mut pk2, 0);
    packed_flush(&mut pk2, 0, false);
    packed_compact_evict(&mut pk2, 4, 3);
    packed_recover(&mut pk2);
    write_seed(
        root,
        target,
        "02_compact_lru_and_compact_packed.bin",
        &build_index_packed_input(true, true, b"\x01\xff\x00\x00bad", &idx2, &pk2),
    );

    // Seed 3: WideRow promotion (len > 4 MiB + offset > 64 MiB), flush & recover.
    let mut idx3 = Vec::new();
    idx_commit_whole(&mut idx3, 0, 0, 4, 4);
    idx_commit_whole(&mut idx3, 0, 1, 8, 8);
    idx_evict_superseded(&mut idx3, 0, 1);
    idx_remove_block(&mut idx3, 0, 1);

    let mut pk3 = Vec::new();
    packed_insert(&mut pk3, 0, 3, true, false, false); // len > 4 MiB -> WideRow
    packed_insert(&mut pk3, 1, 1, true, true, true); // offset > 64 MiB -> WideRow
    packed_flush(&mut pk3, 0, true);
    packed_flush(&mut pk3, 0, false);
    packed_insert(&mut pk3, 2, 0, true, false, false); // unflushed tail dropped on recover
    packed_recover(&mut pk3);
    write_seed(
        root,
        target,
        "03_wide_row_flush_and_recover.bin",
        &build_index_packed_input(false, true, b"raw-key-edge\x00\xff", &idx3, &pk3),
    );

    // Seed 4: Superseded versions with unrelated object, old versions, and pinned sibling!
    let mut idx4 = Vec::new();
    idx_commit_whole(&mut idx4, 1, 0, 4, 4); // unrelated object key=1 -> MUST stay
    idx_commit_whole(&mut idx4, 0, 0, 4, 4); // superseded v0 whole -> MUST be evicted
    idx_init_paged(&mut idx4, 0, 1, 0);
    idx_mark_page(&mut idx4, 0, 1, 0, 2); // superseded v1 page 0 unpinned -> MUST be evicted
    idx_mark_page(&mut idx4, 0, 1, 1, 2); // superseded v1 page 1 pinned -> MUST stay
    idx_pin(&mut idx4, 0, 1, Some(1), true);
    idx_commit_whole(&mut idx4, 0, 2, 8, 8); // kept v2 whole -> MUST stay
    idx_evict_superseded(&mut idx4, 0, 2);
    idx_pin(&mut idx4, 0, 1, Some(1), false);
    idx_evict_superseded(&mut idx4, 0, 2); // now unpinned v1 page 1 MUST be evicted!

    let mut pk4 = Vec::new();
    packed_insert(&mut pk4, 0, 1, false, false, false);
    packed_insert(&mut pk4, 9, 0, false, false, false);
    packed_seal(&mut pk4, 0);
    packed_relocate(&mut pk4, 0);
    write_seed(
        root,
        target,
        "04_superseded_versions_and_pins.bin",
        &build_index_packed_input(true, false, b"\x00\x00\x00\x00", &idx4, &pk4),
    );

    // Seed 5: Key codec edge cases + compact LRU + compact packed evict/recover.
    let mut idx5 = Vec::new();
    idx_init_paged(&mut idx5, 2, 0, 0);
    idx_mark_page(&mut idx5, 2, 0, 0, 4);
    idx_mark_page(&mut idx5, 2, 0, 0, 8); // replacement
    idx_mark_page(&mut idx5, 2, 0, 1, 4);
    idx_commit_whole(&mut idx5, 2, 1, 4, 4);
    idx_evict_superseded(&mut idx5, 2, 1);

    let mut pk5 = Vec::new();
    packed_insert(&mut pk5, 0, 0, false, true, false);
    packed_insert(&mut pk5, 1, 3, false, false, true);
    packed_flush(&mut pk5, 0, false);
    packed_seal(&mut pk5, 0);
    packed_compact_evict(&mut pk5, 2, 2);
    packed_recover(&mut pk5);
    write_seed(
        root,
        target,
        "05_key_codec_edge_cases_and_evict.bin",
        &build_index_packed_input(
            true,
            true,
            b"\x04escaped\x00path\x000123456789abcdef",
            &idx5,
            &pk5,
        ),
    );

    // Committed regressions for Findings 4 and 6:
    // 1. Exact Finding 4 counterexample: InitPaged(0,0,0), MarkPage(0,0,0,1), MarkPage(0,0,0,2)
    //    in both legacy and compact LRU modes.
    let mut reg_dup = Vec::new();
    idx_init_paged(&mut reg_dup, 0, 0, 0);
    idx_mark_page(&mut reg_dup, 0, 0, 0, 1);
    idx_mark_page(&mut reg_dup, 0, 0, 0, 2);
    write_regression(
        root,
        target,
        "mark_page_replacement_legacy.bin",
        &build_index_packed_input(false, false, b"", &reg_dup, &[]),
    );
    write_regression(
        root,
        target,
        "mark_page_replacement_compact.bin",
        &build_index_packed_input(true, false, b"", &reg_dup, &[]),
    );

    // 2. Exact Finding 6 regression: unrelated object + old versions + pinned sibling.
    write_regression(
        root,
        target,
        "superseded_victims_exact_set_legacy.bin",
        &build_index_packed_input(false, false, b"", &idx4, &[]),
    );
    write_regression(
        root,
        target,
        "superseded_victims_exact_set_compact.bin",
        &build_index_packed_input(true, false, b"", &idx4, &[]),
    );
}
