//! Amazon S3-compatible read adapter.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use sha2::{Digest, Sha256};
use talon_backend::{
    HttpRequestBody, HttpResponse, HttpStreamResponse, Method, S3Backend, S3ListRequest,
    S3MultipartRequest, S3PresignedQuery,
};
use talon_cache_client::{BlockReader, CacheReadError, FileView, DEFAULT_TRANSFER_CHUNK_BYTES};
use talon_core::{Backend, ObjectId, Version};
use tokio::io::AsyncWriteExt;

use self::s3_delete_xml::{parse_delete_objects, DeleteXmlError};
use crate::authorization::RequestAuthorization;
use crate::read_conditions::{byte_range, origin_conditions, RangeError};
use crate::{
    AuthenticatedPrincipal, EffectiveDecision, FailureReason, GatewayAccess,
    GatewayAccessRequirement, GatewayAdapter, GatewayOperation, GatewayOutcome,
    GatewayRequestContext, GatewayResponse, GatewayRoute, GatewayTarget, ProviderProtocol,
    S3_CACHE_MARK_HEADER,
};

const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

/// Ceiling on a DeleteObjects body, which is the one request body the gateway
/// must hold in memory: it is parsed to authorize each key and then forwarded
/// unchanged, so it can neither stream nor spool. Derived from the protocol
/// rather than configured — the largest legitimate document, 1000 keys of
/// 1024 bytes with every byte entity-escaped plus framing, stays under it —
/// which also keeps the path independent of the object-upload body limit an
/// operator may raise for large writes.
const MAX_DELETE_OBJECTS_BODY_BYTES: u64 = 8 * 1024 * 1024;

type CacheStream = Pin<Box<dyn Stream<Item = Result<Bytes, CacheReadError>> + Send>>;

/// Exact cache range requested by the S3 adapter.
pub struct S3CacheRequest<'a> {
    /// Stable object identity.
    pub object: &'a ObjectId,
    /// Authoritative origin ETag.
    pub version: &'a Version,
    /// Authoritative whole-object size.
    pub object_size: u64,
    /// First requested byte.
    pub offset: u64,
    /// Number of requested bytes.
    pub len: u64,
    /// Talon cache block size.
    pub block_size: u32,
    /// Maximum emitted stream chunk size.
    pub chunk_size: u32,
}

/// Incoming S3 addressing and cache behavior.
#[derive(Debug, Clone)]
pub struct S3AdapterConfig {
    /// Host suffix after the bucket in virtual-host-style requests.
    pub endpoint_suffix: String,
    /// Region clients must use in their SigV4 credential scope. Returned by
    /// `GetBucketLocation` so SDKs resolve the gateway's signing region, which
    /// can differ from the origin bucket's real region.
    pub region: String,
    /// Whether incoming requests use `/bucket/key` paths.
    pub path_style: bool,
    /// Talon cache block size.
    pub block_size: u32,
    /// Maximum worker response chunk passed to one HTTP frame.
    pub transfer_chunk_bytes: u32,
    /// Default route for ordinary object reads.
    pub default_route: GatewayRoute,
    /// Maximum active multipart uploads tracked by one gateway process.
    pub max_multipart_uploads: usize,
    /// Lifetime of an inactive multipart binding.
    pub multipart_state_ttl: Duration,
}

impl S3AdapterConfig {
    /// AWS virtual-host-style endpoint for one region.
    pub fn aws(region: impl AsRef<str>) -> Self {
        Self {
            endpoint_suffix: format!("s3.{}.amazonaws.com", region.as_ref()),
            region: region.as_ref().to_string(),
            path_style: false,
            block_size: 256 * 1024 * 1024,
            transfer_chunk_bytes: DEFAULT_TRANSFER_CHUNK_BYTES,
            default_route: GatewayRoute::Cache,
            max_multipart_uploads: 1024,
            multipart_state_ttl: Duration::from_secs(24 * 60 * 60),
        }
    }

    /// Path-style endpoint used by S3-compatible services and emulators.
    pub fn path_style(endpoint_suffix: impl Into<String>) -> Self {
        Self {
            endpoint_suffix: endpoint_suffix.into(),
            path_style: true,
            ..Self::aws("us-east-1")
        }
    }

    fn validate(&self) -> Result<(), S3RequestError> {
        if self.endpoint_suffix.is_empty()
            || self.region.is_empty()
            || self.block_size == 0
            || self.transfer_chunk_bytes == 0
            || self.max_multipart_uploads == 0
            || self.multipart_state_ttl.is_zero()
        {
            return Err(S3RequestError::invalid(
                "InvalidArgument",
                "S3 endpoint and cache sizes must be configured",
            ));
        }
        Ok(())
    }
}

/// Cache streaming interface shared by the production reader and tests.
pub trait S3Cache: Send + Sync + 'static {
    /// Whether the published placement can serve cache-only reads.
    fn has_serving_workers(&self) -> bool {
        true
    }

    /// Stream one exact object range from Talon.
    fn stream(&self, request: S3CacheRequest<'_>) -> Result<CacheStream, CacheReadError>;

    /// Drop local placement knowledge after an origin mutation commits.
    fn invalidate_object(&self, _object: &ObjectId) -> usize {
        0
    }
}

impl S3Cache for BlockReader {
    fn has_serving_workers(&self) -> bool {
        BlockReader::has_serving_workers(self)
    }

    fn stream(&self, request: S3CacheRequest<'_>) -> Result<CacheStream, CacheReadError> {
        let file = FileView {
            object: request.object,
            block_size: request.block_size,
            version: request.version,
            size: request.object_size,
        };
        self.stream_range(&file, request.offset, request.len, request.chunk_size)
            .map(|stream| Box::pin(stream) as CacheStream)
    }

    fn invalidate_object(&self, object: &ObjectId) -> usize {
        BlockReader::invalidate_object(self, object)
    }
}

mod aws_chunked;
mod multipart;
mod mutations;
mod origin;
mod reads;
mod response;
pub mod s3_auth;
mod s3_delete_xml;
#[cfg(test)]
mod tests;
mod write_body;

#[cfg(feature = "fuzzing")]
pub use self::aws_chunked::{decode_aws_chunked, ChecksumAlgorithm, ChunkDecodeError};
#[cfg(test)]
use multipart::MultipartBinding;
use multipart::MultipartRegistry;
pub use origin::S3Origin;
use response::*;
use write_body::*;

/// S3 protocol adapter over Talon and a scoped origin identity.
pub struct S3Adapter {
    config: S3AdapterConfig,
    cache: Option<Arc<dyn S3Cache>>,
    origin: Arc<dyn S3Origin>,
    uploads: MultipartRegistry,
}

impl S3Adapter {
    /// Construct an S3 compatibility adapter.
    pub fn new(
        config: S3AdapterConfig,
        cache: Arc<dyn S3Cache>,
        origin: Arc<dyn S3Origin>,
    ) -> Result<Self, String> {
        Self::build(config, Some(cache), origin)
    }

    /// Construct an adapter for an origin route without a placement client.
    pub fn origin_only(config: S3AdapterConfig, origin: Arc<dyn S3Origin>) -> Result<Self, String> {
        if config.default_route != GatewayRoute::Origin {
            return Err("an adapter without a cache requires the origin route".into());
        }
        Self::build(config, None, origin)
    }

    fn build(
        config: S3AdapterConfig,
        cache: Option<Arc<dyn S3Cache>>,
        origin: Arc<dyn S3Origin>,
    ) -> Result<Self, String> {
        config.validate().map_err(|error| error.message)?;
        Ok(Self {
            uploads: MultipartRegistry::new(
                config.max_multipart_uploads,
                config.multipart_state_ttl,
            ),
            config,
            cache,
            origin,
        })
    }
}

#[derive(Debug)]
struct ParsedTarget {
    bucket: String,
    key: Option<String>,
}

/// Bucket-level probes that carry no object key.
#[derive(Debug, PartialEq, Eq)]
enum BucketProbe {
    /// `HEAD /<bucket>` existence check, passed through to the origin.
    Head,
    /// `GET /<bucket>?location` signing-region query, answered locally.
    Location,
}

/// In S3 a query parameter is not a modifier on the path's operation, it
/// selects a different one: `DELETE /bucket/key` removes the object while
/// `DELETE /bucket/key?tagging` removes only its tags and keeps the object.
/// Ignoring a sub-resource the gateway does not implement would therefore run
/// a different request than the client sent — silently, and for `?tagging`
/// destructively — so an unrecognized key is refused for every method and
/// every target.
///
/// This runs before dispatch on both the classification and handling paths.
/// The bucket-level V1 listing shape stays checked separately because it must
/// also reject sub-resources this parser does recognize.
fn require_known_sub_resources(query: &S3Query) -> Result<(), S3RequestError> {
    if let Some(name) = query.unknown.as_deref() {
        return Err(S3RequestError::invalid(
            "NotImplemented",
            format!("the {name} sub-resource is not supported"),
        ));
    }
    Ok(())
}

/// A bucket-level `GET` is a V1 listing only when its query carries nothing
/// but listing parameters. Known sub-resources (`uploads`), multipart
/// parameters, unrecognized query keys (`versions`, `acl`, ...), and
/// unsupported `list-type` values name different S3 operations, so they are
/// rejected rather than approximated by a listing.
fn require_v1_list_shape(query: &S3Query) -> Result<(), S3RequestError> {
    if query.list_type.is_some() {
        return Err(S3RequestError::invalid(
            "InvalidArgument",
            "list-type must be 2",
        ));
    }
    if query.uploads.is_some()
        || query.upload_id.is_some()
        || query.part_number.is_some()
        || query.part_number_marker.is_some()
        || query.max_parts.is_some()
        || query.delete.is_some()
        || query.fetch_owner.is_some()
        || query.unknown.is_some()
    {
        return Err(S3RequestError::invalid(
            "NotImplemented",
            "bucket sub-resource requests are not supported",
        ));
    }
    Ok(())
}

/// A bucket-level `POST` is a DeleteObjects request only when its query is
/// exactly the bare `delete` sub-resource. Any other parameter names a
/// different operation, so the combination is rejected rather than guessed.
fn require_delete_objects_shape(query: &S3Query) -> Result<(), S3RequestError> {
    let bare_delete = query.delete.as_deref() == Some("")
        && query.list_type.is_none()
        && query.prefix.is_none()
        && query.delimiter.is_none()
        && query.continuation_token.is_none()
        && query.max_keys.is_none()
        && query.encoding_type.is_none()
        && query.fetch_owner.is_none()
        && query.uploads.is_none()
        && query.upload_id.is_none()
        && query.part_number.is_none()
        && query.part_number_marker.is_none()
        && query.max_parts.is_none()
        && query.location.is_none()
        && query.marker.is_none()
        && query.unknown.is_none();
    if !bare_delete {
        return Err(S3RequestError::invalid(
            "InvalidRequest",
            "invalid DeleteObjects request",
        ));
    }
    Ok(())
}
fn bucket_probe(
    method: &axum::http::Method,
    target: &ParsedTarget,
    query: &S3Query,
) -> Option<BucketProbe> {
    if target.key.is_some() {
        return None;
    }
    match *method {
        axum::http::Method::HEAD => Some(BucketProbe::Head),
        axum::http::Method::GET if query.location.is_some() => Some(BucketProbe::Location),
        _ => None,
    }
}

fn parse_target(
    request: &Request,
    config: &S3AdapterConfig,
) -> Result<ParsedTarget, S3RequestError> {
    let segments = request
        .uri()
        .path()
        .trim_start_matches('/')
        .split('/')
        .collect::<Vec<_>>();
    let (bucket, key_index) = if config.path_style {
        let bucket = segments.first().copied().unwrap_or_default();
        (decode_path(bucket)?, 1)
    } else {
        let host = request
            .headers()
            .get(header::HOST)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| S3RequestError::invalid("InvalidURI", "missing Host header"))?;
        let host = host.split(':').next().unwrap_or(host);
        let suffix = format!(".{}", config.endpoint_suffix);
        let bucket = host.strip_suffix(&suffix).ok_or_else(|| {
            S3RequestError::invalid("InvalidURI", "host is not the configured S3 endpoint")
        })?;
        (bucket.to_string(), 0)
    };
    if bucket.is_empty() {
        return Err(S3RequestError::invalid("InvalidURI", "missing bucket"));
    }
    let raw_key = segments.get(key_index..).unwrap_or_default().join("/");
    let key = if raw_key.is_empty() {
        None
    } else {
        Some(decode_path(&raw_key)?)
    };
    Ok(ParsedTarget { bucket, key })
}

/// Exercise strict S3 DeleteObjects XML parsing for fuzzing.
#[cfg(feature = "fuzzing")]
pub fn fuzz_parse_delete_objects(body: &[u8]) -> Option<Vec<String>> {
    parse_delete_objects(body).ok()
}

/// Exercise S3 target, query, range, and mutation header parsers for fuzzing.
#[cfg(feature = "fuzzing")]
pub fn fuzz_classify_request(request: &Request, path_style: bool, object_size: u64) {
    let config = if path_style {
        S3AdapterConfig::path_style("s3.us-east-1.amazonaws.com")
    } else {
        S3AdapterConfig::aws("us-east-1")
    };
    let _ = parse_target(request, &config);
    if let Ok(query) = S3Query::parse(request.uri().query()) {
        let _ = require_known_sub_resources(&query);
        let _ = require_v1_list_shape(&query);
        let _ = require_delete_objects_shape(&query);
        let _ = query.max_keys();
        let copy = request.headers().contains_key("x-amz-copy-source");
        let _ = query.multipart_operation(request.method(), copy);
    }
    let _ = reads::requested_range(request.headers(), object_size);
    let _ = reads::conditional_headers(request.headers());
    let _ = mutation_headers(request.headers(), false);
    let _ = mutation_headers(request.headers(), true);
}

fn validate_percent_encoding(value: &str, component: &str) -> Result<(), S3RequestError> {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len()
                || !bytes[index + 1].is_ascii_hexdigit()
                || !bytes[index + 2].is_ascii_hexdigit()
            {
                return Err(S3RequestError::invalid(
                    "InvalidURI",
                    format!("{component} contains malformed percent encoding"),
                ));
            }
            index += 3;
        } else {
            index += 1;
        }
    }
    Ok(())
}

fn decode_path(value: &str) -> Result<String, S3RequestError> {
    validate_percent_encoding(value, "path")?;
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map(|decoded| decoded.into_owned())
        .map_err(|_| S3RequestError::invalid("InvalidURI", "path is not valid UTF-8"))
}

#[derive(Default)]
struct S3Query {
    list_type: Option<String>,
    prefix: Option<String>,
    delimiter: Option<String>,
    continuation_token: Option<String>,
    max_keys: Option<String>,
    encoding_type: Option<String>,
    fetch_owner: Option<bool>,
    uploads: Option<String>,
    upload_id: Option<String>,
    part_number: Option<String>,
    part_number_marker: Option<String>,
    max_parts: Option<String>,
    location: Option<String>,
    marker: Option<String>,
    delete: Option<String>,
    /// First query key outside the recognized set, kept so bucket-level
    /// requests can reject unknown sub-resources instead of approximating
    /// them with a listing.
    unknown: Option<String>,
}

impl S3Query {
    fn parse(query: Option<&str>) -> Result<Self, S3RequestError> {
        validate_percent_encoding(query.unwrap_or_default(), "query")?;
        let mut parsed = Self::default();
        for (name, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
            match name.as_ref() {
                "list-type" => parsed.list_type = Some(value.into_owned()),
                "prefix" => parsed.prefix = Some(value.into_owned()),
                "delimiter" => parsed.delimiter = Some(value.into_owned()),
                "continuation-token" => parsed.continuation_token = Some(value.into_owned()),
                "max-keys" => parsed.max_keys = Some(value.into_owned()),
                "encoding-type" => parsed.encoding_type = Some(value.into_owned()),
                "fetch-owner" => {
                    parsed.fetch_owner = Some(value.parse().map_err(|_| {
                        S3RequestError::invalid(
                            "InvalidArgument",
                            "fetch-owner must be true or false",
                        )
                    })?)
                }
                "uploads" => set_query_value(&mut parsed.uploads, value.into_owned(), "uploads")?,
                "uploadId" => {
                    set_query_value(&mut parsed.upload_id, value.into_owned(), "uploadId")?
                }
                "partNumber" => {
                    set_query_value(&mut parsed.part_number, value.into_owned(), "partNumber")?
                }
                "part-number-marker" => set_query_value(
                    &mut parsed.part_number_marker,
                    value.into_owned(),
                    "part-number-marker",
                )?,
                "max-parts" => {
                    set_query_value(&mut parsed.max_parts, value.into_owned(), "max-parts")?
                }
                "location" => {
                    set_query_value(&mut parsed.location, value.into_owned(), "location")?
                }
                "marker" => set_query_value(&mut parsed.marker, value.into_owned(), "marker")?,
                "delete" => set_query_value(&mut parsed.delete, value.into_owned(), "delete")?,
                // `x-amz-` is AWS's reserved parameter namespace, not a
                // sub-resource: presigned requests carry their whole SigV4
                // credential there, and the signature and payload declaration
                // are read from the raw query by the authenticator. Recording
                // them as unrecognized sub-resources would reject every
                // presigned URL.
                other
                    if other.len() > 6 && other.as_bytes()[..6].eq_ignore_ascii_case(b"x-amz-") => {
                }
                other => {
                    if parsed.unknown.is_none() {
                        parsed.unknown = Some(other.to_string());
                    }
                }
            }
        }
        if let Some(value) = parsed.encoding_type.as_deref() {
            if value != "url" {
                return Err(S3RequestError::invalid(
                    "InvalidArgument",
                    "encoding-type must be url",
                ));
            }
        }
        Ok(parsed)
    }

    fn multipart_operation(
        &self,
        method: &axum::http::Method,
        copy: bool,
    ) -> Result<Option<MultipartOperation>, S3RequestError> {
        let multipart = self.uploads.is_some()
            || self.upload_id.is_some()
            || self.part_number.is_some()
            || self.part_number_marker.is_some()
            || self.max_parts.is_some();
        if !multipart {
            return Ok(None);
        }
        if let Some(value) = self.uploads.as_deref() {
            if method == axum::http::Method::POST
                && value.is_empty()
                && self.upload_id.is_none()
                && self.part_number.is_none()
                && self.part_number_marker.is_none()
                && self.max_parts.is_none()
            {
                return Ok(Some(MultipartOperation::Create));
            }
            return Err(S3RequestError::invalid(
                "InvalidRequest",
                "invalid CreateMultipartUpload request",
            ));
        }
        let upload_id = self
            .upload_id
            .as_deref()
            .filter(|value| !value.is_empty() && value.len() <= 2048)
            .ok_or_else(|| S3RequestError::invalid("InvalidArgument", "uploadId is invalid"))?
            .to_string();
        match *method {
            axum::http::Method::PUT => {
                if self.part_number_marker.is_some() || self.max_parts.is_some() {
                    return Err(S3RequestError::invalid(
                        "InvalidArgument",
                        "invalid UploadPart request",
                    ));
                }
                let part_number = parse_part_number(self.part_number.as_deref())?;
                Ok(Some(MultipartOperation::UploadPart {
                    upload_id,
                    part_number,
                    copy,
                }))
            }
            axum::http::Method::GET if self.part_number.is_none() => {
                let part_number_marker = self
                    .part_number_marker
                    .as_deref()
                    .map(parse_part_marker)
                    .transpose()?;
                let max_parts = self
                    .max_parts
                    .as_deref()
                    .map(parse_max_parts)
                    .transpose()?
                    .unwrap_or(1000);
                Ok(Some(MultipartOperation::ListParts {
                    upload_id,
                    part_number_marker,
                    max_parts,
                }))
            }
            axum::http::Method::POST
                if self.part_number.is_none()
                    && self.part_number_marker.is_none()
                    && self.max_parts.is_none() =>
            {
                Ok(Some(MultipartOperation::Complete { upload_id }))
            }
            axum::http::Method::DELETE
                if self.part_number.is_none()
                    && self.part_number_marker.is_none()
                    && self.max_parts.is_none() =>
            {
                Ok(Some(MultipartOperation::Abort { upload_id }))
            }
            _ => Err(S3RequestError::invalid(
                "InvalidRequest",
                "unsupported multipart request shape",
            )),
        }
    }

    fn is_list_v2(&self) -> bool {
        self.list_type.as_deref() == Some("2")
    }

    fn max_keys(&self) -> Result<u32, S3RequestError> {
        match self.max_keys.as_deref() {
            None => Ok(1000),
            Some(value) => value
                .parse::<u32>()
                .ok()
                .filter(|value| *value <= 1000)
                .ok_or_else(|| {
                    S3RequestError::invalid(
                        "InvalidArgument",
                        "max-keys must be between 0 and 1000",
                    )
                }),
        }
    }
}

fn set_query_value(
    slot: &mut Option<String>,
    value: String,
    name: &str,
) -> Result<(), S3RequestError> {
    if slot.replace(value).is_some() {
        return Err(S3RequestError::invalid(
            "InvalidArgument",
            format!("{name} must occur exactly once"),
        ));
    }
    Ok(())
}

fn parse_part_number(value: Option<&str>) -> Result<u16, S3RequestError> {
    value
        .and_then(|value| value.parse::<u16>().ok())
        .filter(|value| (1..=10_000).contains(value))
        .ok_or_else(|| {
            S3RequestError::invalid("InvalidArgument", "partNumber must be between 1 and 10000")
        })
}

fn parse_part_marker(value: &str) -> Result<u16, S3RequestError> {
    value
        .parse::<u16>()
        .ok()
        .filter(|value| *value <= 10_000)
        .ok_or_else(|| S3RequestError::invalid("InvalidArgument", "part-number-marker is invalid"))
}

fn parse_max_parts(value: &str) -> Result<u16, S3RequestError> {
    value
        .parse::<u16>()
        .ok()
        .filter(|value| *value <= 1000)
        .ok_or_else(|| S3RequestError::invalid("InvalidArgument", "max-parts is invalid"))
}

#[derive(Debug)]
enum MultipartOperation {
    Create,
    UploadPart {
        upload_id: String,
        part_number: u16,
        copy: bool,
    },
    ListParts {
        upload_id: String,
        part_number_marker: Option<u16>,
        max_parts: u16,
    },
    Complete {
        upload_id: String,
    },
    Abort {
        upload_id: String,
    },
}

impl MultipartOperation {
    fn upload_id(&self) -> Option<&str> {
        match self {
            Self::Create => None,
            Self::UploadPart { upload_id, .. }
            | Self::ListParts { upload_id, .. }
            | Self::Complete { upload_id }
            | Self::Abort { upload_id } => Some(upload_id),
        }
    }

    fn query(&self) -> String {
        match self {
            Self::Create => "uploads=".into(),
            Self::UploadPart {
                upload_id,
                part_number,
                ..
            } => format!(
                "partNumber={part_number}&uploadId={}",
                encode_query_value(upload_id)
            ),
            Self::ListParts {
                upload_id,
                part_number_marker,
                max_parts,
            } => {
                let mut query = format!("uploadId={}", encode_query_value(upload_id));
                if let Some(marker) = part_number_marker {
                    query.push_str(&format!("&part-number-marker={marker}"));
                }
                query.push_str(&format!("&max-parts={max_parts}"));
                query
            }
            Self::Complete { upload_id } | Self::Abort { upload_id } => {
                format!("uploadId={}", encode_query_value(upload_id))
            }
        }
    }
}

fn encode_query_value(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char);
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

fn multipart_principal(request: &Request) -> Result<AuthenticatedPrincipal, S3RequestError> {
    request
        .extensions()
        .get::<AuthenticatedPrincipal>()
        .cloned()
        .ok_or_else(S3RequestError::access_denied)
}

fn cache_decision(headers: &HeaderMap) -> Result<EffectiveDecision, S3RequestError> {
    let mut values = headers.get_all(S3_CACHE_MARK_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(EffectiveDecision::default());
    };
    if values.next().is_some() {
        return Err(S3RequestError::invalid(
            "InvalidRequest",
            "cache decision must occur exactly once",
        ));
    }
    EffectiveDecision::parse(
        value
            .to_str()
            .map_err(|_| S3RequestError::invalid("InvalidRequest", "cache decision is invalid"))?,
    )
    .map_err(|_| S3RequestError::invalid("InvalidRequest", "cache decision is invalid"))
}

fn single_content_length(headers: &HeaderMap) -> Result<u64, S3RequestError> {
    let values = headers.get_all(header::CONTENT_LENGTH);
    let mut values = values.iter();
    let value = values.next().ok_or_else(|| {
        S3RequestError::invalid("MissingContentLength", "Content-Length is required")
    })?;
    if values.next().is_some() {
        return Err(S3RequestError::invalid(
            "InvalidArgument",
            "Content-Length must occur exactly once",
        ));
    }
    value
        .to_str()
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| S3RequestError::invalid("InvalidArgument", "Content-Length is invalid"))
}

fn payload_declaration(request: &Request) -> Result<String, S3RequestError> {
    if let Some(value) = request.headers().get("x-amz-content-sha256") {
        return value
            .to_str()
            .map(str::to_string)
            .map_err(|_| S3RequestError::invalid("InvalidArgument", "payload hash is invalid"));
    }
    for (name, value) in
        url::form_urlencoded::parse(request.uri().query().unwrap_or_default().as_bytes())
    {
        if name.eq_ignore_ascii_case("X-Amz-Content-Sha256") {
            return Ok(value.into_owned());
        }
    }
    Ok("UNSIGNED-PAYLOAD".into())
}

fn mutation_headers(
    headers: &HeaderMap,
    copy: bool,
) -> Result<Vec<(String, String)>, S3RequestError> {
    const EXACT: [&str; 19] = [
        "cache-control",
        "content-disposition",
        "content-encoding",
        "content-language",
        "content-md5",
        "content-type",
        "expires",
        "if-match",
        "if-none-match",
        "x-amz-acl",
        "x-amz-checksum-algorithm",
        "x-amz-copy-source",
        "x-amz-copy-source-range",
        "x-amz-metadata-directive",
        "x-amz-storage-class",
        "x-amz-tagging",
        "x-amz-tagging-directive",
        "x-amz-server-side-encryption",
        "x-amz-server-side-encryption-aws-kms-key-id",
    ];
    let mut output = Vec::new();
    for (name, value) in headers {
        let name = name.as_str().to_ascii_lowercase();
        let allowed = EXACT.contains(&name.as_str())
            || name.starts_with("x-amz-meta-")
            || name.starts_with("x-amz-checksum-")
            || (copy && name.starts_with("x-amz-copy-source-if-"));
        if !allowed || (!copy && name.starts_with("x-amz-copy-")) {
            continue;
        }
        if output
            .iter()
            .any(|(existing, _): &(String, String)| existing == &name)
        {
            return Err(S3RequestError::invalid(
                "InvalidArgument",
                format!("{name} must occur exactly once"),
            ));
        }
        let value = value.to_str().map_err(|_| {
            S3RequestError::invalid("InvalidArgument", format!("{name} is invalid"))
        })?;
        output.push((name, value.to_string()));
    }
    Ok(output)
}

fn copy_source(headers: &HeaderMap) -> Result<Option<ObjectId>, S3RequestError> {
    let Some(value) = headers.get("x-amz-copy-source") else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| S3RequestError::invalid("InvalidArgument", "copy source is invalid"))?;
    if value.contains('?') {
        return Err(S3RequestError::invalid(
            "NotImplemented",
            "versioned CopyObject is not supported",
        ));
    }
    let decoded = decode_path(value.trim_start_matches('/'))?;
    let (bucket, key) = decoded
        .split_once('/')
        .filter(|(bucket, key)| !bucket.is_empty() && !key.is_empty())
        .ok_or_else(|| S3RequestError::invalid("InvalidArgument", "copy source is invalid"))?;
    Ok(Some(ObjectId::new(Backend::S3, bucket, key)))
}
#[async_trait]
impl GatewayAdapter for S3Adapter {
    fn protocol(&self) -> ProviderProtocol {
        ProviderProtocol::S3
    }

    fn cache_ready(&self) -> bool {
        self.config.default_route != GatewayRoute::CacheOnly
            || self
                .cache
                .as_ref()
                .is_some_and(|cache| cache.has_serving_workers())
    }

    fn access(
        &self,
        request: &Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayAccess, Box<GatewayResponse>> {
        self.classify_access(request)
            .map_err(|error| Box::new(error_response(error, &context.request_id)))
    }

    async fn handle(&self, request: Request, context: GatewayRequestContext) -> GatewayResponse {
        match self.handle_request(request, &context).await {
            Ok(response) => response,
            Err(error) => error_response(error, &context.request_id),
        }
    }
}

impl S3Adapter {
    fn classify_access(&self, request: &Request) -> Result<GatewayAccess, S3RequestError> {
        let target = parse_target(request, &self.config)?;
        let query = S3Query::parse(request.uri().query())?;
        require_known_sub_resources(&query)?;
        if request.method() == axum::http::Method::GET && target.key.is_none() && query.is_list_v2()
        {
            return Ok(GatewayAccess {
                operation: GatewayOperation::List,
                provider_account: None,
                target: GatewayTarget::Namespace {
                    backend: Backend::S3,
                    namespace: target.bucket,
                    prefix: query.prefix,
                },
                additional: Vec::new(),
            });
        }
        if bucket_probe(request.method(), &target, &query).is_some() {
            return Ok(GatewayAccess {
                operation: GatewayOperation::Probe,
                provider_account: None,
                target: GatewayTarget::Namespace {
                    backend: Backend::S3,
                    namespace: target.bucket,
                    prefix: None,
                },
                additional: Vec::new(),
            });
        }
        if request.method() == axum::http::Method::POST
            && target.key.is_none()
            && query.delete.is_some()
        {
            require_delete_objects_shape(&query)?;
            return Ok(GatewayAccess {
                operation: GatewayOperation::Delete,
                provider_account: None,
                target: GatewayTarget::NamespaceBodyObjects {
                    backend: Backend::S3,
                    namespace: target.bucket,
                },
                additional: Vec::new(),
            });
        }
        if request.method() == axum::http::Method::GET && target.key.is_none() {
            require_v1_list_shape(&query)?;
            return Ok(GatewayAccess {
                operation: GatewayOperation::List,
                provider_account: None,
                target: GatewayTarget::Namespace {
                    backend: Backend::S3,
                    namespace: target.bucket,
                    prefix: query.prefix,
                },
                additional: Vec::new(),
            });
        }
        let key = target
            .key
            .ok_or_else(|| S3RequestError::invalid("InvalidURI", "request has no object key"))?;
        if query.delete.is_some() {
            return Err(S3RequestError::invalid(
                "InvalidRequest",
                "delete is a bucket-level sub-resource",
            ));
        }
        let multipart = query.multipart_operation(
            request.method(),
            request.headers().contains_key("x-amz-copy-source"),
        )?;
        let operation = match multipart.as_ref() {
            Some(MultipartOperation::ListParts { .. }) => GatewayOperation::List,
            Some(MultipartOperation::Abort { .. }) => GatewayOperation::Delete,
            Some(_) => GatewayOperation::Write,
            None => match *request.method() {
                axum::http::Method::HEAD => GatewayOperation::Stat,
                axum::http::Method::GET => GatewayOperation::Read,
                axum::http::Method::PUT | axum::http::Method::POST => GatewayOperation::Write,
                axum::http::Method::DELETE => GatewayOperation::Delete,
                _ => GatewayOperation::Unsupported,
            },
        };
        let mut access = GatewayAccess {
            operation,
            provider_account: None,
            target: GatewayTarget::Object(ObjectId::new(Backend::S3, target.bucket, key)),
            additional: Vec::new(),
        };
        if request.method() == axum::http::Method::PUT {
            if let Some(source) = copy_source(request.headers())? {
                access.additional.push(GatewayAccessRequirement {
                    operation: GatewayOperation::Read,
                    provider_account: None,
                    target: GatewayTarget::Object(source),
                });
            }
        }
        Ok(access)
    }

    async fn handle_request(
        &self,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let target = parse_target(&request, &self.config)?;
        let query = S3Query::parse(request.uri().query())?;
        require_known_sub_resources(&query)?;
        if request.method() == axum::http::Method::GET && target.key.is_none() && query.is_list_v2()
        {
            return self.list(target.bucket, query, context).await;
        }
        match bucket_probe(request.method(), &target, &query) {
            Some(BucketProbe::Head) => return self.head_bucket(target.bucket, context).await,
            Some(BucketProbe::Location) => return Ok(self.bucket_location(target.bucket, context)),
            None => {}
        }
        if request.method() == axum::http::Method::POST
            && target.key.is_none()
            && query.delete.is_some()
        {
            require_delete_objects_shape(&query)?;
            return self.delete_objects(target.bucket, request, context).await;
        }
        if request.method() == axum::http::Method::GET && target.key.is_none() {
            require_v1_list_shape(&query)?;
            return self.list_v1(target.bucket, query, context).await;
        }
        let key = target
            .key
            .ok_or_else(|| S3RequestError::invalid("InvalidURI", "request has no object key"))?;
        if query.delete.is_some() {
            return Err(S3RequestError::invalid(
                "InvalidRequest",
                "delete is a bucket-level sub-resource",
            ));
        }
        let object = ObjectId::new(Backend::S3, target.bucket, key);
        if let Some(operation) = query.multipart_operation(
            request.method(),
            request.headers().contains_key("x-amz-copy-source"),
        )? {
            return self.multipart(object, operation, request, context).await;
        }
        match *request.method() {
            axum::http::Method::HEAD => self.head(object, request.headers(), context).await,
            axum::http::Method::GET => self.get(object, request.headers(), context).await,
            axum::http::Method::PUT => self.put(object, request, context).await,
            axum::http::Method::DELETE => self.delete(object, request.headers(), context).await,
            _ => Err(S3RequestError {
                status: StatusCode::METHOD_NOT_ALLOWED,
                code: "MethodNotAllowed",
                message: "The specified method is not allowed".into(),
                failure: FailureReason::Unsupported,
                content_range: None,
                indeterminate_commit: false,
            }),
        }
    }
}
