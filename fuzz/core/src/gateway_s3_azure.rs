//! L1 fuzz target for `talon-gateway` S3 SigV4 / XML / aws-chunked and Azure SharedKey / SAS parsers.

use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::Request;
use bytes::Bytes;
use futures::StreamExt;
use talon_gateway::azure::azure_auth::{AzureClientIdentity, AzureStorageAuthenticator};
use talon_gateway::s3::s3_auth::{S3ClientIdentity, S3SigV4Authenticator};
use talon_gateway::s3::{decode_aws_chunked, ChecksumAlgorithm};
use talon_gateway::{AuthenticatedPrincipal, EffectiveDecision};

const MAX_FUZZ_BYTES: usize = 256 * 1024;

// Deterministic reference clock: 2026-08-09T12:00:00Z.
const FIXED_NOW_SECS: u64 = 1_786_276_800;

fn fixed_now() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(FIXED_NOW_SECS)
}

fn s3_authenticator() -> &'static S3SigV4Authenticator {
    static AUTH: OnceLock<S3SigV4Authenticator> = OnceLock::new();
    AUTH.get_or_init(|| {
        S3SigV4Authenticator::new(
            "us-east-1",
            vec![
                S3ClientIdentity {
                    access_key_id: "AKIDEXAMPLE".into(),
                    secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
                    session_token: None,
                    principal: AuthenticatedPrincipal::new("reader", "account-a"),
                },
                S3ClientIdentity {
                    access_key_id: "AKIDTEMP".into(),
                    secret_access_key: "temp-secret-key".into(),
                    session_token: Some("session-token-1".into()),
                    principal: AuthenticatedPrincipal::new("temp-reader", "account-a"),
                },
            ],
            Duration::from_secs(15 * 60),
        )
        .expect("static S3 authenticator config is valid")
    })
}

fn azure_authenticator(https: bool) -> &'static AzureStorageAuthenticator {
    static HTTP_AUTH: OnceLock<AzureStorageAuthenticator> = OnceLock::new();
    static HTTPS_AUTH: OnceLock<AzureStorageAuthenticator> = OnceLock::new();
    let cell = if https { &HTTPS_AUTH } else { &HTTP_AUTH };
    cell.get_or_init(|| {
        AzureStorageAuthenticator::new(
            "devstoreaccount1",
            vec![AzureClientIdentity {
                account_key: "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==".into(),
                principal: AuthenticatedPrincipal::new("azure-reader", "devstoreaccount1"),
            }],
            Duration::from_secs(15 * 60),
            https,
        )
        .expect("static Azure authenticator config is valid")
    })
}

/// Exercise S3 and Azure authentication, query/header/range classification, XML, and aws-chunked.
pub fn fuzz(data: &[u8]) {
    if data.len() > MAX_FUZZ_BYTES {
        return;
    }

    // 1. Strict S3 DeleteObjects XML parser and lenient backend XML listing helpers.
    let _ = talon_gateway::s3::fuzz_parse_delete_objects(data);
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = EffectiveDecision::parse(text);
        let _ = talon_backend::xml::elements(text, "Key");
        let _ = talon_backend::xml::blocks(text, "Contents");
        let _ = talon_backend::xml::blocks(text, "Blob");
        let _ = talon_backend::xml::element(text, "UploadId");
        let _ = talon_backend::xml::unescape(text);
    }

    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    match mode % 4 {
        0 => exercise_s3_request(rest),
        1 => exercise_azure_request(rest),
        2 => exercise_aws_chunked(rest),
        _ => {
            exercise_s3_request(rest);
            exercise_azure_request(rest);
        }
    }
}

fn build_request_from_bytes(input: &[u8]) -> Option<(Request, bool, u64)> {
    if input.len() < 4 {
        return None;
    }
    let method = match input[0] % 5 {
        0 => "GET",
        1 => "HEAD",
        2 => "PUT",
        3 => "POST",
        _ => "DELETE",
    };
    let path_style = input[1] & 1 != 0;
    let object_size = match input[2] % 5 {
        0 => 0,
        1 => 1,
        2 => 4096,
        3 => 1 << 20,
        _ => u64::MAX,
    };
    let text = std::str::from_utf8(&input[3..]).ok()?;
    let mut lines = text.lines();
    let raw_uri = lines.next().unwrap_or("/");
    let uri = if raw_uri.starts_with('/') {
        raw_uri.to_string()
    } else {
        format!("/{raw_uri}")
    };
    let mut builder = Request::builder().method(method).uri(uri);
    for line in lines.take(32) {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim();
            let value = value.trim();
            if !name.is_empty() {
                builder = builder.header(name, value);
            }
        }
    }
    let request = builder.body(Body::empty()).ok()?;
    Some((request, path_style, object_size))
}

fn exercise_s3_request(input: &[u8]) {
    let Some((request, path_style, object_size)) = build_request_from_bytes(input) else {
        return;
    };
    let _ = s3_authenticator().authenticate_at(&request, fixed_now());
    talon_gateway::s3::fuzz_classify_request(&request, path_style, object_size);
}

fn exercise_azure_request(input: &[u8]) {
    let Some((request, path_style, object_size)) = build_request_from_bytes(input) else {
        return;
    };
    let _ = azure_authenticator(false).authenticate_at(&request, fixed_now());
    let _ = azure_authenticator(true).authenticate_at(&request, fixed_now());
    talon_gateway::azure::fuzz_classify_request(&request, path_style, object_size);
}

fn exercise_aws_chunked(input: &[u8]) {
    if input.len() < 4 {
        return;
    }
    let algorithm = match input[0] % 5 {
        0 => None,
        1 => Some(ChecksumAlgorithm::Crc32),
        2 => Some(ChecksumAlgorithm::Crc32c),
        3 => Some(ChecksumAlgorithm::Crc64Nvme),
        _ => Some(ChecksumAlgorithm::Sha256),
    };
    let split = usize::from(input[1] % 32).max(1);
    let declared = u64::from(u16::from_le_bytes([input[2], input[3]]));
    let wire = &input[4..];

    let pieces: Vec<Result<Bytes, String>> = wire
        .chunks(split)
        .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
        .collect();
    let source = futures::stream::iter(pieces);
    let mut stream = Box::pin(decode_aws_chunked(source, declared, algorithm));

    futures::executor::block_on(async {
        let mut decoded = 0u64;
        while let Some(item) = stream.next().await {
            match item {
                Ok(bytes) => {
                    decoded = decoded.saturating_add(bytes.len() as u64);
                    assert!(decoded <= declared);
                }
                Err(_) => {
                    // Polling past an error must yield None, never panic.
                    assert!(stream.next().await.is_none());
                    break;
                }
            }
        }
    });
}
