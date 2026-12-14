//! Azure Blob Storage read adapter.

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
use talon_backend::{
    AzureBackend, AzureSas, HttpMutationError, HttpRequestBody, HttpResponse, HttpStreamResponse,
    Method,
};
use talon_cache_client::{BlockReader, CacheReadError, FileView, DEFAULT_TRANSFER_CHUNK_BYTES};
use talon_core::{Backend, ObjectId, Version};

use crate::read_conditions::{byte_range, origin_conditions, RangeError};
use crate::{
    AuthenticatedPrincipal, EffectiveDecision, FailureReason, GatewayAccess, GatewayAdapter,
    GatewayOperation, GatewayOutcome, GatewayRequestContext, GatewayResponse, GatewayRoute,
    GatewayTarget, ProviderProtocol, AZURE_CACHE_MARK_HEADER,
};

const AZURE_API_VERSION: &str = "2021-12-02";
const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

type CacheStream = Pin<Box<dyn Stream<Item = Result<Bytes, CacheReadError>> + Send>>;

/// Exact cache range requested by the protocol adapter.
pub struct AzureCacheRequest<'a> {
    /// Stable object identity.
    pub object: &'a ObjectId,
    /// Authoritative origin version.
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

/// Azure request addressing and cache behavior.
#[derive(Debug, Clone)]
pub struct AzureAdapterConfig {
    /// The only storage account served by this process.
    pub account: String,
    /// Public-cloud host suffix used by virtual-host requests.
    pub endpoint_suffix: String,
    /// Whether incoming requests use Azurite-style `/account/container/blob` paths.
    pub path_style: bool,
    /// Talon cache block size.
    pub block_size: u32,
    /// Maximum worker response chunk passed to one HTTP body frame.
    pub transfer_chunk_bytes: u32,
    /// Default route for ordinary object reads.
    pub default_route: GatewayRoute,
    /// Maximum active block-staging bindings tracked by one process.
    pub max_block_bindings: usize,
    /// Lifetime of an inactive block-staging binding.
    pub block_binding_ttl: Duration,
}

impl AzureAdapterConfig {
    /// Public Azure endpoint for one account.
    pub fn public_cloud(account: impl Into<String>) -> Self {
        Self {
            account: account.into(),
            endpoint_suffix: "blob.core.windows.net".into(),
            path_style: false,
            block_size: 256 * 1024 * 1024,
            transfer_chunk_bytes: DEFAULT_TRANSFER_CHUNK_BYTES,
            default_route: GatewayRoute::Cache,
            max_block_bindings: 1024,
            block_binding_ttl: Duration::from_secs(24 * 60 * 60),
        }
    }

    /// Azurite-style path addressing for one account.
    pub fn path_style(account: impl Into<String>) -> Self {
        Self {
            path_style: true,
            ..Self::public_cloud(account)
        }
    }

    fn validate(&self) -> Result<(), AzureRequestError> {
        if self.account.is_empty()
            || self.block_size == 0
            || self.transfer_chunk_bytes == 0
            || self.max_block_bindings == 0
            || self.block_binding_ttl.is_zero()
        {
            return Err(AzureRequestError::invalid(
                "InvalidHeaderValue",
                "Azure adapter account and cache sizes must be configured",
            ));
        }
        Ok(())
    }
}

/// Cache streaming seam used by the production reader and focused adapter tests.
pub trait AzureCache: Send + Sync + 'static {
    /// Whether the published placement can serve cache-only reads.
    fn has_serving_workers(&self) -> bool {
        true
    }

    /// Stream one exact object range from Talon.
    fn stream(&self, request: AzureCacheRequest<'_>) -> Result<CacheStream, CacheReadError>;

    /// Invalidate every cached placement for one blob after a confirmed mutation.
    fn invalidate_object(&self, _object: &ObjectId) -> usize {
        0
    }
}

impl AzureCache for BlockReader {
    fn has_serving_workers(&self) -> bool {
        BlockReader::has_serving_workers(self)
    }

    fn stream(&self, request: AzureCacheRequest<'_>) -> Result<CacheStream, CacheReadError> {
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

pub mod azure_auth;
mod mutations;
mod origin;
mod reads;
mod response;
#[cfg(test)]
mod tests;

use mutations::BlockRegistry;
pub use origin::AzureOrigin;
#[cfg(test)]
use reads::requested_range;
use response::*;

/// Azure protocol adapter over a Talon cache and scoped origin identity.
pub struct AzureBlobAdapter {
    config: AzureAdapterConfig,
    cache: Option<Arc<dyn AzureCache>>,
    origin: Arc<dyn AzureOrigin>,
    blocks: BlockRegistry,
}

impl AzureBlobAdapter {
    /// Construct one-account Azure compatibility adapter.
    pub fn new(
        config: AzureAdapterConfig,
        cache: Arc<dyn AzureCache>,
        origin: Arc<dyn AzureOrigin>,
    ) -> Result<Self, String> {
        Self::build(config, Some(cache), origin)
    }

    /// Construct an adapter for an origin route without a placement client.
    pub fn origin_only(
        config: AzureAdapterConfig,
        origin: Arc<dyn AzureOrigin>,
    ) -> Result<Self, String> {
        if config.default_route != GatewayRoute::Origin {
            return Err("an adapter without a cache requires the origin route".into());
        }
        Self::build(config, None, origin)
    }

    fn build(
        config: AzureAdapterConfig,
        cache: Option<Arc<dyn AzureCache>>,
        origin: Arc<dyn AzureOrigin>,
    ) -> Result<Self, String> {
        config.validate().map_err(|error| error.message)?;
        Ok(Self {
            blocks: BlockRegistry::new(config.max_block_bindings, config.block_binding_ttl),
            config,
            cache,
            origin,
        })
    }
}
#[derive(Debug)]
struct ParsedTarget {
    container: String,
    blob: Option<String>,
}

fn parse_target(
    request: &Request,
    config: &AzureAdapterConfig,
) -> Result<ParsedTarget, AzureRequestError> {
    let raw_segments = request
        .uri()
        .path()
        .trim_start_matches('/')
        .split('/')
        .collect::<Vec<_>>();
    let (account, container_index) = if config.path_style {
        let raw_account = raw_segments.first().copied().unwrap_or_default();
        (Some(decode_path(raw_account)?), 1)
    } else {
        let host = request
            .headers()
            .get(header::HOST)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| AzureRequestError::invalid("InvalidUri", "missing Host header"))?;
        let host = host.split(':').next().unwrap_or(host);
        let suffix = format!(".{}", config.endpoint_suffix);
        let account = host.strip_suffix(&suffix).ok_or_else(|| {
            AzureRequestError::invalid("InvalidUri", "host is not an Azure Blob endpoint")
        })?;
        (Some(account.to_string()), 0)
    };
    if account.as_deref() != Some(config.account.as_str()) {
        return Err(AzureRequestError::invalid(
            "InvalidUri",
            "request targets a different storage account",
        ));
    }
    let container = raw_segments
        .get(container_index)
        .copied()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| AzureRequestError::invalid("InvalidUri", "missing container"))?;
    let container = decode_path(container)?;
    let raw_blob = raw_segments
        .get(container_index + 1..)
        .unwrap_or_default()
        .join("/");
    let blob = if raw_blob.is_empty() {
        None
    } else {
        Some(decode_path(&raw_blob)?)
    };
    Ok(ParsedTarget { container, blob })
}

/// Exercise Azure target, query, range, and mutation header parsers for fuzzing.
#[cfg(feature = "fuzzing")]
pub fn fuzz_classify_request(request: &Request, path_style: bool, object_size: u64) {
    let config = if path_style {
        AzureAdapterConfig::path_style("devstoreaccount1")
    } else {
        AzureAdapterConfig::public_cloud("devstoreaccount1")
    };
    let _ = parse_target(request, &config);
    if let Ok(query) = AzureQuery::parse(request.uri().query()) {
        let _ = query.max_results();
        if let Ok(Some(mutation)) = classify_mutation(request, &query, &config) {
            let _ = mutation_headers(request.headers(), &mutation);
        }
    }
    let _ = reads::requested_range(request.headers(), object_size);
}

fn decode_path(value: &str) -> Result<String, AzureRequestError> {
    validate_percent_encoding(value, "path")?;
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map(|decoded| decoded.into_owned())
        .map_err(|_| AzureRequestError::invalid("InvalidUri", "path is not valid UTF-8"))
}

fn validate_percent_encoding(value: &str, component: &str) -> Result<(), AzureRequestError> {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len()
                || !bytes[index + 1].is_ascii_hexdigit()
                || !bytes[index + 2].is_ascii_hexdigit()
            {
                return Err(AzureRequestError::invalid(
                    "InvalidUri",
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

#[derive(Default)]
struct AzureQuery {
    restype: Option<String>,
    comp: Option<String>,
    prefix: Option<String>,
    delimiter: Option<String>,
    marker: Option<String>,
    maxresults: Option<String>,
    blockid: Option<String>,
    blocklisttype: Option<String>,
}

impl AzureQuery {
    fn parse(query: Option<&str>) -> Result<Self, AzureRequestError> {
        validate_percent_encoding(query.unwrap_or_default(), "query")?;
        let mut parsed = Self::default();
        for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
            match key.as_ref() {
                "restype" => set_query_value(&mut parsed.restype, value.into_owned(), "restype")?,
                "comp" => set_query_value(&mut parsed.comp, value.into_owned(), "comp")?,
                "prefix" => set_query_value(&mut parsed.prefix, value.into_owned(), "prefix")?,
                "delimiter" => {
                    set_query_value(&mut parsed.delimiter, value.into_owned(), "delimiter")?
                }
                "marker" => set_query_value(&mut parsed.marker, value.into_owned(), "marker")?,
                "maxresults" => {
                    set_query_value(&mut parsed.maxresults, value.into_owned(), "maxresults")?
                }
                "blockid" => set_query_value(&mut parsed.blockid, value.into_owned(), "blockid")?,
                "blocklisttype" => set_query_value(
                    &mut parsed.blocklisttype,
                    value.into_owned(),
                    "blocklisttype",
                )?,
                _ => {}
            }
        }
        Ok(parsed)
    }

    fn is_list(&self) -> bool {
        self.restype.as_deref() == Some("container") && self.comp.as_deref() == Some("list")
    }

    fn max_results(&self) -> Result<u32, AzureRequestError> {
        match self.maxresults.as_deref() {
            None => Ok(5000),
            Some(value) => value
                .parse::<u32>()
                .ok()
                .filter(|value| (1..=5000).contains(value))
                .ok_or_else(|| {
                    AzureRequestError::invalid(
                        "InvalidQueryParameterValue",
                        "maxresults must be between 1 and 5000",
                    )
                }),
        }
    }
}

fn set_query_value(
    slot: &mut Option<String>,
    value: String,
    name: &str,
) -> Result<(), AzureRequestError> {
    if slot.replace(value).is_some() {
        return Err(AzureRequestError::invalid(
            "InvalidQueryParameterValue",
            format!("{name} must occur exactly once"),
        ));
    }
    Ok(())
}

#[derive(Debug)]
enum AzureMutation {
    PutBlob,
    Copy {
        source: ObjectId,
    },
    SetMetadata,
    SetProperties,
    Delete,
    PutBlock {
        block_id: String,
        source: Option<ObjectId>,
    },
    PutBlockList,
    GetBlockList {
        kind: BlockListKind,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockListKind {
    Committed,
    Uncommitted,
    All,
}

impl BlockListKind {
    fn parse(value: Option<&str>) -> Result<Self, AzureRequestError> {
        match value {
            Some("committed") => Ok(Self::Committed),
            Some("uncommitted") => Ok(Self::Uncommitted),
            Some("all") => Ok(Self::All),
            _ => Err(AzureRequestError::invalid(
                "InvalidQueryParameterValue",
                "blocklisttype must be committed, uncommitted, or all",
            )),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Committed => "committed",
            Self::Uncommitted => "uncommitted",
            Self::All => "all",
        }
    }
}

fn encode_query_value(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char)
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

fn classify_mutation(
    request: &Request,
    query: &AzureQuery,
    config: &AzureAdapterConfig,
) -> Result<Option<AzureMutation>, AzureRequestError> {
    match *request.method() {
        axum::http::Method::PUT => match query.comp.as_deref() {
            None if request.headers().contains_key("x-ms-copy-source") => {
                Ok(Some(AzureMutation::Copy {
                    source: copy_source(request.headers(), config)?,
                }))
            }
            None => {
                require_block_blob(request.headers())?;
                Ok(Some(AzureMutation::PutBlob))
            }
            Some("metadata") if !request.headers().contains_key("x-ms-copy-source") => {
                Ok(Some(AzureMutation::SetMetadata))
            }
            Some("properties") if !request.headers().contains_key("x-ms-copy-source") => {
                Ok(Some(AzureMutation::SetProperties))
            }
            Some("block") => {
                let block_id = query
                    .blockid
                    .clone()
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| {
                        AzureRequestError::invalid(
                            "InvalidQueryParameterValue",
                            "blockid is required",
                        )
                    })?;
                let source = request
                    .headers()
                    .contains_key("x-ms-copy-source")
                    .then(|| copy_source(request.headers(), config))
                    .transpose()?;
                Ok(Some(AzureMutation::PutBlock { block_id, source }))
            }
            Some("blocklist") if !request.headers().contains_key("x-ms-copy-source") => {
                Ok(Some(AzureMutation::PutBlockList))
            }
            _ => Err(AzureRequestError::unsupported(
                "the requested blob PUT operation is not supported",
            )),
        },
        axum::http::Method::DELETE if query.comp.is_none() => Ok(Some(AzureMutation::Delete)),
        axum::http::Method::DELETE => Err(AzureRequestError::unsupported(
            "the requested blob DELETE operation is not supported",
        )),
        axum::http::Method::GET if query.comp.as_deref() == Some("blocklist") => {
            Ok(Some(AzureMutation::GetBlockList {
                kind: BlockListKind::parse(query.blocklisttype.as_deref())?,
            }))
        }
        _ => Ok(None),
    }
}

fn require_block_blob(headers: &HeaderMap) -> Result<(), AzureRequestError> {
    let mut values = headers.get_all("x-ms-blob-type").iter();
    let value = values
        .next()
        .and_then(|value| value.to_str().ok())
        .filter(|value| *value == "BlockBlob")
        .ok_or_else(|| {
            AzureRequestError::invalid("InvalidHeaderValue", "x-ms-blob-type must be BlockBlob")
        })?;
    let _ = value;
    if values.next().is_some() {
        return Err(AzureRequestError::invalid(
            "InvalidHeaderValue",
            "x-ms-blob-type must occur exactly once",
        ));
    }
    Ok(())
}

fn copy_source(
    headers: &HeaderMap,
    config: &AzureAdapterConfig,
) -> Result<ObjectId, AzureRequestError> {
    let mut values = headers.get_all("x-ms-copy-source").iter();
    let value = values
        .next()
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            AzureRequestError::invalid("InvalidHeaderValue", "copy source is invalid")
        })?;
    if values.next().is_some() {
        return Err(AzureRequestError::invalid(
            "InvalidHeaderValue",
            "x-ms-copy-source must occur exactly once",
        ));
    }
    let source = url::Url::parse(value)
        .map_err(|_| AzureRequestError::invalid("InvalidHeaderValue", "copy source is invalid"))?;
    if !matches!(source.scheme(), "http" | "https")
        || !source.username().is_empty()
        || source.password().is_some()
        || source.query().is_some()
        || source.fragment().is_some()
    {
        return Err(AzureRequestError::invalid(
            "CopySourceNotSupported",
            "copy source credentials, versions, and fragments are not supported",
        ));
    }
    let segments = source
        .path()
        .trim_start_matches('/')
        .split('/')
        .collect::<Vec<_>>();
    let public_account = source.host_str().and_then(|host| {
        host.strip_suffix(&format!(".{}", config.endpoint_suffix))
            .map(str::to_string)
    });
    let (account, container_index) = if let Some(account) = public_account {
        (Some(account), 0)
    } else if config.path_style {
        (
            segments
                .first()
                .map(|segment| decode_path(segment))
                .transpose()?,
            1,
        )
    } else {
        return Err(AzureRequestError::invalid(
            "CopySourceNotSupported",
            "copy source must use the configured storage endpoint",
        ));
    };
    if account.as_deref() != Some(config.account.as_str()) {
        return Err(AzureRequestError::invalid(
            "CopySourceNotSupported",
            "copy source must belong to the configured storage account",
        ));
    }
    let container = segments
        .get(container_index)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            AzureRequestError::invalid("InvalidHeaderValue", "copy source is invalid")
        })?;
    let blob = segments
        .get(container_index + 1..)
        .unwrap_or_default()
        .join("/");
    if blob.is_empty() {
        return Err(AzureRequestError::invalid(
            "InvalidHeaderValue",
            "copy source must identify a blob",
        ));
    }
    Ok(ObjectId::new(
        Backend::Azure,
        decode_path(container)?,
        decode_path(&blob)?,
    ))
}

fn single_content_length(headers: &HeaderMap) -> Result<u64, AzureRequestError> {
    if headers.contains_key(header::TRANSFER_ENCODING) {
        return Err(AzureRequestError::invalid(
            "InvalidHeaderValue",
            "Transfer-Encoding is not supported for Azure mutations",
        ));
    }
    let mut values = headers.get_all(header::CONTENT_LENGTH).iter();
    let value = values.next().ok_or_else(|| {
        AzureRequestError::invalid("MissingRequiredHeader", "Content-Length is required")
    })?;
    if values.next().is_some() {
        return Err(AzureRequestError::invalid(
            "InvalidHeaderValue",
            "Content-Length must occur exactly once",
        ));
    }
    value
        .to_str()
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| {
            AzureRequestError::invalid("InvalidHeaderValue", "Content-Length is invalid")
        })
}

fn require_empty_body(headers: &HeaderMap) -> Result<(), AzureRequestError> {
    if headers.contains_key(header::TRANSFER_ENCODING) {
        return Err(AzureRequestError::invalid(
            "InvalidHeaderValue",
            "this operation requires an empty body",
        ));
    }
    if headers.contains_key(header::CONTENT_LENGTH) && single_content_length(headers)? != 0 {
        return Err(AzureRequestError::invalid(
            "InvalidHeaderValue",
            "this operation requires an empty body",
        ));
    }
    Ok(())
}

fn mutation_headers(
    headers: &HeaderMap,
    mutation: &AzureMutation,
) -> Result<Vec<(String, String)>, AzureRequestError> {
    const CONDITIONS: [&str; 6] = [
        "if-match",
        "if-none-match",
        "if-modified-since",
        "if-unmodified-since",
        "x-ms-if-tags",
        "x-ms-lease-id",
    ];
    const CONTENT: [&str; 8] = [
        "cache-control",
        "content-disposition",
        "content-encoding",
        "content-language",
        "content-md5",
        "content-type",
        "expires",
        "x-ms-content-crc64",
    ];
    let mut output = Vec::new();
    for (name, value) in headers {
        let name = name.as_str().to_ascii_lowercase();
        let allowed = CONDITIONS.contains(&name.as_str())
            || match mutation {
                AzureMutation::PutBlob => {
                    CONTENT.contains(&name.as_str())
                        || name.starts_with("x-ms-meta-")
                        || matches!(
                            name.as_str(),
                            "x-ms-tags"
                                | "x-ms-access-tier"
                                | "x-ms-encryption-scope"
                                | "x-ms-encryption-key"
                                | "x-ms-encryption-key-sha256"
                        )
                }
                AzureMutation::Copy { .. } => {
                    name.starts_with("x-ms-meta-")
                        || name.starts_with("x-ms-source-if-")
                        || matches!(
                            name.as_str(),
                            "x-ms-requires-sync"
                                | "x-ms-source-lease-id"
                                | "x-ms-source-content-md5"
                                | "x-ms-metadata-directive"
                                | "x-ms-tags"
                                | "x-ms-access-tier"
                        )
                }
                AzureMutation::SetMetadata => name.starts_with("x-ms-meta-"),
                AzureMutation::SetProperties => {
                    CONTENT.contains(&name.as_str()) || name.starts_with("x-ms-blob-content-")
                }
                AzureMutation::Delete => name == "x-ms-delete-snapshots",
                AzureMutation::PutBlock { source, .. } => {
                    matches!(
                        name.as_str(),
                        "content-md5"
                            | "x-ms-content-crc64"
                            | "x-ms-encryption-scope"
                            | "x-ms-encryption-key"
                            | "x-ms-encryption-key-sha256"
                    ) || (source.is_some()
                        && (name.starts_with("x-ms-source-if-")
                            || matches!(
                                name.as_str(),
                                "x-ms-source-range"
                                    | "x-ms-source-content-md5"
                                    | "x-ms-source-content-crc64"
                            )))
                }
                AzureMutation::PutBlockList => {
                    CONTENT.contains(&name.as_str())
                        || name.starts_with("x-ms-blob-content-")
                        || name.starts_with("x-ms-meta-")
                        || matches!(name.as_str(), "x-ms-tags" | "x-ms-access-tier")
                }
                AzureMutation::GetBlockList { .. } => false,
            };
        if !allowed {
            continue;
        }
        if output
            .iter()
            .any(|(existing, _): &(String, String)| existing == &name)
        {
            return Err(AzureRequestError::invalid(
                "InvalidHeaderValue",
                format!("{name} must occur exactly once"),
            ));
        }
        let value = value.to_str().map_err(|_| {
            AzureRequestError::invalid("InvalidHeaderValue", format!("{name} is invalid"))
        })?;
        output.push((name, value.to_string()));
    }
    Ok(output)
}

fn block_principal(request: &Request) -> Result<AuthenticatedPrincipal, AzureRequestError> {
    request
        .extensions()
        .get::<AuthenticatedPrincipal>()
        .cloned()
        .ok_or_else(|| AzureRequestError {
            status: StatusCode::FORBIDDEN,
            code: "AuthorizationFailure",
            message: "the request is not authorized for this block operation".into(),
            failure: FailureReason::Authorization,
            content_range: None,
            indeterminate_commit: false,
        })
}

fn block_cache_decision(headers: &HeaderMap) -> Result<EffectiveDecision, AzureRequestError> {
    let mut values = headers.get_all(AZURE_CACHE_MARK_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(EffectiveDecision::default());
    };
    if values.next().is_some() {
        return Err(AzureRequestError::invalid(
            "InvalidHeaderValue",
            "cache decision must occur exactly once",
        ));
    }
    EffectiveDecision::parse(value.to_str().map_err(|_| {
        AzureRequestError::invalid("InvalidHeaderValue", "cache decision is invalid")
    })?)
    .map_err(|_| AzureRequestError::invalid("InvalidHeaderValue", "cache decision is invalid"))
}
#[async_trait]
impl GatewayAdapter for AzureBlobAdapter {
    fn protocol(&self) -> ProviderProtocol {
        ProviderProtocol::Azure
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

impl AzureBlobAdapter {
    fn classify_access(&self, request: &Request) -> Result<GatewayAccess, AzureRequestError> {
        let target = parse_target(request, &self.config)?;
        let query = AzureQuery::parse(request.uri().query())?;
        if request.method() == axum::http::Method::GET && target.blob.is_none() && query.is_list() {
            return Ok(GatewayAccess {
                operation: GatewayOperation::List,
                provider_account: Some(self.config.account.clone()),
                target: GatewayTarget::Namespace {
                    backend: Backend::Azure,
                    namespace: target.container,
                    prefix: query.prefix,
                },
                additional: Vec::new(),
            });
        }
        let blob = target.blob.ok_or_else(|| {
            AzureRequestError::invalid("InvalidUri", "request does not identify a blob")
        })?;
        let mutation = classify_mutation(request, &query, &self.config)?;
        let operation = match mutation.as_ref() {
            Some(AzureMutation::Delete) => GatewayOperation::Delete,
            Some(AzureMutation::GetBlockList { .. }) => GatewayOperation::Read,
            Some(_) => GatewayOperation::Write,
            None => match *request.method() {
                axum::http::Method::HEAD => GatewayOperation::Stat,
                axum::http::Method::GET => GatewayOperation::Read,
                _ => GatewayOperation::Unsupported,
            },
        };
        let mut access = GatewayAccess {
            operation,
            provider_account: Some(self.config.account.clone()),
            target: GatewayTarget::Object(ObjectId::new(Backend::Azure, target.container, blob)),
            additional: Vec::new(),
        };
        let source = match mutation {
            Some(AzureMutation::Copy { source }) => Some(source),
            Some(AzureMutation::PutBlock { source, .. }) => source,
            _ => None,
        };
        if let Some(source) = source {
            access.additional.push(crate::GatewayAccessRequirement {
                operation: GatewayOperation::Read,
                provider_account: Some(self.config.account.clone()),
                target: GatewayTarget::Object(source),
            });
        }
        Ok(access)
    }

    async fn handle_request(
        &self,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        let target = parse_target(&request, &self.config)?;
        let query = AzureQuery::parse(request.uri().query())?;
        if request.method() == axum::http::Method::GET && target.blob.is_none() && query.is_list() {
            return self.list(target.container, query, context).await;
        }
        let blob = target.blob.ok_or_else(|| {
            AzureRequestError::invalid("InvalidUri", "request does not identify a blob")
        })?;
        let object = ObjectId::new(Backend::Azure, target.container, blob);
        if let Some(mutation) = classify_mutation(&request, &query, &self.config)? {
            return match mutation {
                AzureMutation::PutBlob => self.put(object, request, context).await,
                AzureMutation::Copy { source } => {
                    self.copy(object, source, request.headers(), context).await
                }
                AzureMutation::SetMetadata => {
                    self.put_subresource(object, "comp=metadata", request.headers(), context)
                        .await
                }
                AzureMutation::SetProperties => {
                    self.put_subresource(object, "comp=properties", request.headers(), context)
                        .await
                }
                AzureMutation::Delete => self.delete(object, request.headers(), context).await,
                AzureMutation::PutBlock { block_id, source } => {
                    self.put_block(object, block_id, source, request, context)
                        .await
                }
                AzureMutation::PutBlockList => self.put_block_list(object, request, context).await,
                AzureMutation::GetBlockList { kind } => {
                    self.get_block_list(object, kind, request, context).await
                }
            };
        }
        match *request.method() {
            axum::http::Method::HEAD => self.head(object, request.headers(), context).await,
            axum::http::Method::GET => self.get(object, request.headers(), context).await,
            _ => Err(AzureRequestError::unsupported(
                "the requested HTTP method is not supported",
            )),
        }
    }
}
