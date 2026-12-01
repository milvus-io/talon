//! Environment-configured Talon object-store gateway process.

use std::io::{Error, ErrorKind};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::Deserialize;
use talon_backend::origin::{
    validate_s3_broker_endpoint, AzureCredentialInput, AzureOrigin, AzureOriginInput,
    OriginValidation, S3Origin, S3OriginInput,
};
use talon_backend::{
    AzureBackend, CredentialOptions, CredentialsObserver, ReqwestClient, S3Backend, S3Credentials,
};
use talon_cache_client::{
    BlockReader, CoordinatorClient, PlacementCache, ZoneMatch, ZoneReadObserver,
};
use talon_gateway::azure::{AzureAdapterConfig, AzureBlobAdapter, AzureCache};
use talon_gateway::azure_auth::{AzureClientIdentity, AzureStorageAuthenticator};
use talon_gateway::s3::{S3Adapter, S3AdapterConfig, S3Cache};
use talon_gateway::s3_auth::{S3ClientIdentity, S3SigV4Authenticator};
use talon_gateway::{
    serve, serve_tls, AuthenticatedPrincipal, AuthorizationGrant, AuthorizationPolicy,
    GatewayAdapter, GatewayClientAuthConfig, GatewayClientAuthMode, GatewayConfig, GatewayMetrics,
    GatewayMode, GatewayMtlsIdentity, GatewayOperation, GatewayRoute, GatewayRuntime,
    GatewaySecurity, GatewayTlsConfig, OriginAuthMode, ProviderProtocol,
};
use tokio::net::TcpListener;
use tracing::info;
#[cfg(not(feature = "telemetry"))]
use tracing_subscriber::EnvFilter;

type MainResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct Settings {
    protocol: String,
    bind: SocketAddr,
    mode: GatewayMode,
    origin_auth: OriginAuthMode,
    coordinator: Option<String>,
    block_size: u32,
    transfer_chunk_bytes: u32,
    placement_ttl_ms: u64,
    replicas: u8,
    max_body_bytes: usize,
    request_deadline_ms: u64,
    route: GatewayRoute,
    incoming_path_style: bool,
    endpoint_suffix: Option<String>,
    azure_account: Option<String>,
    azure_endpoint: Option<String>,
    azure_shared_key: Option<String>,
    azure_sas: Option<String>,
    azure_client_identities_path: Option<PathBuf>,
    azure_max_clock_skew_ms: u64,
    azure_max_block_bindings: usize,
    azure_block_binding_ttl_ms: u64,
    s3_region: Option<String>,
    s3_endpoint: Option<String>,
    s3_access_key: Option<String>,
    s3_secret_key: Option<String>,
    s3_session_token: Option<String>,
    s3_client_identities_path: Option<PathBuf>,
    s3_origin_path_style: bool,
    s3_max_clock_skew_ms: u64,
    s3_max_multipart_uploads: usize,
    s3_multipart_ttl_ms: u64,
    authorization_path: Option<PathBuf>,
    auth_reload_ms: u64,
    zone_affinity: bool,
    credentials_source: Option<String>,
    tls: Option<GatewayTlsConfig>,
}

impl Settings {
    fn from_env() -> MainResult<Self> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    fn from_lookup(mut get: impl FnMut(&str) -> Option<String>) -> MainResult<Self> {
        let value = |get: &mut dyn FnMut(&str) -> Option<String>, name: &str| {
            get(name).filter(|value| !value.is_empty())
        };
        let protocol = value(&mut get, "TALON_GATEWAY_PROTOCOL")
            .unwrap_or_else(|| "s3".to_string())
            .to_ascii_lowercase();
        if !matches!(protocol.as_str(), "s3" | "azure") {
            return Err(invalid("TALON_GATEWAY_PROTOCOL must be s3 or azure"));
        }
        let bind: SocketAddr = parse_or(
            value(&mut get, "TALON_GATEWAY_BIND"),
            "127.0.0.1:8080",
            "TALON_GATEWAY_BIND",
        )?;
        let mode = match value(&mut get, "TALON_GATEWAY_MODE").as_deref() {
            None | Some("development") => GatewayMode::Development,
            Some("production") => GatewayMode::Production,
            Some(_) => {
                return Err(invalid(
                    "TALON_GATEWAY_MODE must be development or production",
                ))
            }
        };
        let origin_auth = match value(&mut get, "TALON_GATEWAY_ORIGIN_AUTH").as_deref() {
            None | Some("service") => OriginAuthMode::Service,
            Some("trusted-passthrough") => OriginAuthMode::TrustedPassthrough,
            Some(_) => {
                return Err(invalid(
                    "TALON_GATEWAY_ORIGIN_AUTH must be service or trusted-passthrough",
                ))
            }
        };
        if origin_auth == OriginAuthMode::TrustedPassthrough {
            if mode != GatewayMode::Development {
                return Err(invalid(
                    "trusted-passthrough origin auth requires TALON_GATEWAY_MODE=development",
                ));
            }
            if !bind.ip().is_loopback() {
                return Err(invalid(
                    "trusted-passthrough origin auth requires a loopback bind address",
                ));
            }
        }
        let block_size = parse_or(
            value(&mut get, "TALON_GATEWAY_BLOCK_SIZE"),
            "268435456",
            "TALON_GATEWAY_BLOCK_SIZE",
        )?;
        let transfer_chunk_bytes = parse_or(
            value(&mut get, "TALON_GATEWAY_TRANSFER_CHUNK_BYTES"),
            "1048576",
            "TALON_GATEWAY_TRANSFER_CHUNK_BYTES",
        )?;
        let placement_ttl_ms = parse_or(
            value(&mut get, "TALON_GATEWAY_PLACEMENT_TTL_MS"),
            "5000",
            "TALON_GATEWAY_PLACEMENT_TTL_MS",
        )?;
        let replicas = parse_or(
            value(&mut get, "TALON_GATEWAY_REPLICAS"),
            "1",
            "TALON_GATEWAY_REPLICAS",
        )?;
        let max_body_bytes = parse_or(
            value(&mut get, "TALON_GATEWAY_MAX_BODY_BYTES"),
            "16777216",
            "TALON_GATEWAY_MAX_BODY_BYTES",
        )?;
        let request_deadline_ms = parse_or(
            value(&mut get, "TALON_GATEWAY_REQUEST_DEADLINE_MS"),
            "30000",
            "TALON_GATEWAY_REQUEST_DEADLINE_MS",
        )?;
        let route = match value(&mut get, "TALON_GATEWAY_ROUTE").as_deref() {
            None | Some("cache") => GatewayRoute::Cache,
            Some("cache-only") => GatewayRoute::CacheOnly,
            Some("origin") => GatewayRoute::Origin,
            Some(_) => {
                return Err(invalid(
                    "TALON_GATEWAY_ROUTE must be cache, cache-only, or origin",
                ))
            }
        };
        let coordinator = match route {
            GatewayRoute::Origin => None,
            _ => Some(required(&mut get, "TALON_COORDINATOR_ADDR")?),
        };
        let incoming_path_style = parse_bool(
            value(&mut get, "TALON_GATEWAY_PATH_STYLE").as_deref(),
            false,
            "TALON_GATEWAY_PATH_STYLE",
        )?;
        let auth_reload_ms: u64 = parse_or(
            value(&mut get, "TALON_GATEWAY_AUTH_RELOAD_MS"),
            "5000",
            "TALON_GATEWAY_AUTH_RELOAD_MS",
        )?;
        if auth_reload_ms == 0 {
            return Err(invalid(
                "TALON_GATEWAY_AUTH_RELOAD_MS must be greater than zero",
            ));
        }
        let zone_affinity = parse_bool(
            value(&mut get, "TALON_ZONE_AFFINITY").as_deref(),
            false,
            "TALON_ZONE_AFFINITY",
        )?;
        let tls_certificate = value(&mut get, "TALON_GATEWAY_TLS_CERT_PATH");
        let tls_private_key = value(&mut get, "TALON_GATEWAY_TLS_KEY_PATH");
        let client_auth_mode =
            value(&mut get, "TALON_GATEWAY_TLS_CLIENT_AUTH").unwrap_or_else(|| "off".into());
        let client_ca = value(&mut get, "TALON_GATEWAY_TLS_CLIENT_CA_PATH");
        let trust_domain = value(&mut get, "TALON_GATEWAY_TLS_TRUST_DOMAIN");
        let mtls_identities = value(&mut get, "TALON_GATEWAY_MTLS_IDENTITIES_PATH");
        let client_auth = match client_auth_mode.as_str() {
            "off" if client_ca.is_none() && trust_domain.is_none() && mtls_identities.is_none() => {
                None
            }
            "off" => return Err(invalid(
                "mTLS client settings require TALON_GATEWAY_TLS_CLIENT_AUTH=optional or required",
            )),
            "optional" | "required" => {
                let mode = if client_auth_mode == "optional" {
                    GatewayClientAuthMode::Optional
                } else {
                    GatewayClientAuthMode::Required
                };
                let ca = client_ca.ok_or_else(|| {
                    invalid("TALON_GATEWAY_TLS_CLIENT_CA_PATH is required for mTLS")
                })?;
                let trust_domain = trust_domain.ok_or_else(|| {
                    invalid("TALON_GATEWAY_TLS_TRUST_DOMAIN is required for mTLS")
                })?;
                let identities = mtls_identities.ok_or_else(|| {
                    invalid("TALON_GATEWAY_MTLS_IDENTITIES_PATH is required for mTLS")
                })?;
                Some(load_mtls_identities(
                    Path::new(&identities),
                    PathBuf::from(ca),
                    mode,
                    trust_domain,
                )?)
            }
            _ => {
                return Err(invalid(
                    "TALON_GATEWAY_TLS_CLIENT_AUTH must be off, optional, or required",
                ))
            }
        };
        let tls = match (tls_certificate, tls_private_key) {
            (None, None) if client_auth.is_none() => None,
            (None, None) => return Err(invalid("mTLS requires gateway TLS certificate and key")),
            (Some(certificate_path), Some(private_key_path)) => Some(GatewayTlsConfig {
                certificate_path: certificate_path.into(),
                private_key_path: private_key_path.into(),
                reload_interval: std::time::Duration::from_millis(parse_or(
                    value(&mut get, "TALON_GATEWAY_TLS_RELOAD_MS"),
                    "5000",
                    "TALON_GATEWAY_TLS_RELOAD_MS",
                )?),
                handshake_timeout: std::time::Duration::from_millis(parse_or(
                    value(&mut get, "TALON_GATEWAY_TLS_HANDSHAKE_TIMEOUT_MS"),
                    "10000",
                    "TALON_GATEWAY_TLS_HANDSHAKE_TIMEOUT_MS",
                )?),
                max_concurrent_handshakes: parse_or(
                    value(&mut get, "TALON_GATEWAY_TLS_MAX_HANDSHAKES"),
                    "256",
                    "TALON_GATEWAY_TLS_MAX_HANDSHAKES",
                )?,
                client_auth,
            }),
            _ => return Err(invalid(
                "TALON_GATEWAY_TLS_CERT_PATH and TALON_GATEWAY_TLS_KEY_PATH must be set together",
            )),
        };

        let settings = Self {
            protocol,
            bind,
            mode,
            origin_auth,
            coordinator,
            block_size,
            transfer_chunk_bytes,
            placement_ttl_ms,
            replicas,
            max_body_bytes,
            request_deadline_ms,
            route,
            incoming_path_style,
            endpoint_suffix: value(&mut get, "TALON_GATEWAY_ENDPOINT_SUFFIX"),
            azure_account: value(&mut get, "TALON_GATEWAY_AZURE_ACCOUNT"),
            azure_endpoint: value(&mut get, "TALON_GATEWAY_AZURE_ENDPOINT"),
            azure_shared_key: value(&mut get, "TALON_GATEWAY_AZURE_SHARED_KEY"),
            azure_sas: value(&mut get, "TALON_GATEWAY_AZURE_SAS"),
            azure_client_identities_path: value(
                &mut get,
                "TALON_GATEWAY_AZURE_CLIENT_IDENTITIES_PATH",
            )
            .map(PathBuf::from),
            azure_max_clock_skew_ms: parse_or(
                value(&mut get, "TALON_GATEWAY_AZURE_MAX_CLOCK_SKEW_MS"),
                "900000",
                "TALON_GATEWAY_AZURE_MAX_CLOCK_SKEW_MS",
            )?,
            azure_max_block_bindings: parse_or(
                value(&mut get, "TALON_GATEWAY_AZURE_MAX_BLOCK_BINDINGS"),
                "1024",
                "TALON_GATEWAY_AZURE_MAX_BLOCK_BINDINGS",
            )?,
            azure_block_binding_ttl_ms: parse_or(
                value(&mut get, "TALON_GATEWAY_AZURE_BLOCK_BINDING_TTL_MS"),
                "86400000",
                "TALON_GATEWAY_AZURE_BLOCK_BINDING_TTL_MS",
            )?,
            s3_region: value(&mut get, "TALON_GATEWAY_S3_REGION"),
            s3_endpoint: value(&mut get, "TALON_GATEWAY_S3_ENDPOINT"),
            s3_access_key: value(&mut get, "AWS_ACCESS_KEY_ID"),
            s3_secret_key: value(&mut get, "AWS_SECRET_ACCESS_KEY"),
            s3_session_token: value(&mut get, "AWS_SESSION_TOKEN"),
            s3_client_identities_path: value(&mut get, "TALON_GATEWAY_S3_CLIENT_IDENTITIES_PATH")
                .map(PathBuf::from),
            // OSS and COS S3-compatible endpoints require virtual-host
            // addressing; MinIO/Ceph-style stores require path style.
            s3_origin_path_style: parse_bool(
                value(&mut get, "TALON_GATEWAY_S3_ORIGIN_PATH_STYLE").as_deref(),
                true,
                "TALON_GATEWAY_S3_ORIGIN_PATH_STYLE",
            )?,
            s3_max_clock_skew_ms: parse_or(
                value(&mut get, "TALON_GATEWAY_S3_MAX_CLOCK_SKEW_MS"),
                "900000",
                "TALON_GATEWAY_S3_MAX_CLOCK_SKEW_MS",
            )?,
            s3_max_multipart_uploads: parse_or(
                value(&mut get, "TALON_GATEWAY_S3_MAX_MULTIPART_UPLOADS"),
                "1024",
                "TALON_GATEWAY_S3_MAX_MULTIPART_UPLOADS",
            )?,
            s3_multipart_ttl_ms: parse_or(
                value(&mut get, "TALON_GATEWAY_S3_MULTIPART_TTL_MS"),
                "86400000",
                "TALON_GATEWAY_S3_MULTIPART_TTL_MS",
            )?,
            authorization_path: value(&mut get, "TALON_GATEWAY_AUTHORIZATION_PATH")
                .map(PathBuf::from),
            auth_reload_ms,
            zone_affinity,
            credentials_source: value(&mut get, "TALON_ORIGIN_CREDENTIALS_SOURCE"),
            tls,
        };
        settings.validate_origin_auth()?;
        if settings.protocol == "s3"
            && settings.origin_auth == OriginAuthMode::Service
            && settings.credentials_source.as_deref() == Some("broker")
            && settings.s3_endpoint.is_none()
        {
            let request = value(&mut get, "TALON_CREDENTIAL_BROKER_REQUEST")
                .map(|raw| {
                    serde_json::from_str::<serde_json::Value>(&raw)
                        .map_err(|_| invalid("TALON_CREDENTIAL_BROKER_REQUEST must be valid JSON"))
                })
                .transpose()?;
            if validate_s3_broker_endpoint(None, request.as_ref()).is_err() {
                return Err(invalid(
                    "Ali/Tencent/Huawei Broker credentials require TALON_GATEWAY_S3_ENDPOINT",
                ));
            }
        }
        Ok(settings)
    }

    fn validate_origin_auth(&self) -> MainResult<()> {
        if self.origin_auth != OriginAuthMode::TrustedPassthrough {
            return Ok(());
        }
        if self.s3_client_identities_path.is_some()
            || self.azure_client_identities_path.is_some()
            || self.authorization_path.is_some()
        {
            return Err(invalid(
                "trusted-passthrough origin auth cannot be combined with gateway client identity or authorization policy configuration",
            ));
        }
        Ok(())
    }
}

fn invalid(message: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(Error::new(ErrorKind::InvalidInput, message.into()))
}

fn required(get: &mut dyn FnMut(&str) -> Option<String>, name: &str) -> MainResult<String> {
    get(name)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("{name} is required")))
}

fn parse_or<T: std::str::FromStr>(
    value: Option<String>,
    default: &str,
    name: &str,
) -> MainResult<T> {
    value
        .as_deref()
        .unwrap_or(default)
        .parse()
        .map_err(|_| invalid(format!("{name} is invalid")))
}

fn parse_bool(value: Option<&str>, default: bool, name: &str) -> MainResult<bool> {
    match value {
        None => Ok(default),
        Some(value) => talon_core::parse_bool_value(value)
            .ok_or_else(|| invalid(format!("{name} must be true or false"))),
    }
}

/// Bridges zone-classified cache reads into the gateway registry.
struct ZoneReadMetrics(GatewayMetrics);

impl ZoneReadObserver for ZoneReadMetrics {
    fn worker_read(&self, matched: ZoneMatch, bytes: u64) {
        self.0.record_zone_read(matched.label(), bytes);
    }
}

fn cache_reader(
    settings: &Settings,
    coordinator: CoordinatorClient,
    zone: Option<String>,
    metrics: &GatewayMetrics,
) -> Arc<BlockReader> {
    Arc::new(
        BlockReader::new(
            coordinator,
            Arc::new(PlacementCache::new(settings.placement_ttl_ms)),
            settings.replicas,
        )
        .with_zone_affinity(
            zone,
            settings.zone_affinity,
            Arc::new(ZoneReadMetrics(metrics.clone())),
        ),
    )
}

/// Read direct account-key material only when the shared mode selects AK/SK.
fn azure_static_auth(settings: &Settings) -> MainResult<Option<String>> {
    let mode = talon_backend::CredentialMode::select(
        settings.credentials_source.as_deref(),
        settings.azure_shared_key.is_some() || settings.azure_sas.is_some(),
    )
    .map_err(invalid)?;
    if mode != talon_backend::CredentialMode::AkSk {
        return Ok(None);
    }
    if settings.azure_shared_key.is_some() && settings.azure_sas.is_some() {
        return Err(invalid(
            "set only one of TALON_GATEWAY_AZURE_SHARED_KEY or TALON_GATEWAY_AZURE_SAS",
        ));
    }
    if settings.azure_sas.is_some() {
        if matches!(
            settings.credentials_source.as_deref(),
            None | Some("auto" | "static")
        ) {
            return Ok(None);
        }
        return Err(invalid(
            "fixed Azure SAS is not an AK/SK credential; use broker for refreshed SAS, or iam",
        ));
    }
    Ok(settings.azure_shared_key.clone())
}

fn prepare_azure_origin(settings: &Settings) -> MainResult<AzureOrigin> {
    let account = settings
        .azure_account
        .as_deref()
        .ok_or_else(|| invalid("TALON_GATEWAY_AZURE_ACCOUNT is required"))?;
    let shared_key = azure_static_auth(settings)?;
    let credentials = match (settings.credentials_source.as_deref(), &settings.azure_sas) {
        (None | Some("auto" | "static"), Some(sas)) => {
            AzureCredentialInput::FixedSas(sas.trim_start_matches('?').into())
        }
        _ => AzureCredentialInput::Resolve {
            shared_key,
            options: Box::new(settings.credentials_source.as_deref().into()),
        },
    };
    AzureOrigin::prepare(AzureOriginInput {
        account: account.to_owned(),
        endpoint: settings.azure_endpoint.clone(),
        endpoint_suffix: settings.endpoint_suffix.clone(),
        path_style: None,
        use_ssl: None,
        validation: OriginValidation::Legacy,
        credentials,
    })
    .map_err(invalid)
}

fn prepare_s3_origin(settings: &Settings) -> MainResult<S3Origin> {
    S3Origin::prepare(S3OriginInput {
        region: settings
            .s3_region
            .clone()
            .unwrap_or_else(|| "us-east-1".into()),
        endpoint: settings.s3_endpoint.clone(),
        path_style: settings.s3_endpoint.is_some() && settings.s3_origin_path_style,
        use_ssl: None,
        validation: OriginValidation::Legacy,
        keys: static_s3_credentials(settings)?,
        credentials: CredentialOptions {
            source: settings.credentials_source.clone(),
            s3_region: settings.s3_region.clone(),
            ..Default::default()
        },
    })
    .map_err(invalid)
}

fn azure_adapter(
    settings: &Settings,
    origin: Arc<AzureBackend>,
    cache: Option<Arc<BlockReader>>,
) -> MainResult<Arc<dyn GatewayAdapter>> {
    if settings.origin_auth == OriginAuthMode::TrustedPassthrough {
        return Err(invalid(
            "trusted-passthrough Azure routing is not available in this build",
        ));
    }
    let account = settings
        .azure_account
        .clone()
        .ok_or_else(|| invalid("TALON_GATEWAY_AZURE_ACCOUNT is required"))?;
    let mut config = if settings.incoming_path_style {
        AzureAdapterConfig::path_style(&account)
    } else {
        AzureAdapterConfig::public_cloud(&account)
    };
    if let Some(suffix) = &settings.endpoint_suffix {
        config.endpoint_suffix.clone_from(suffix);
    }
    config.block_size = settings.block_size;
    config.transfer_chunk_bytes = settings.transfer_chunk_bytes;
    config.default_route = settings.route;
    config.max_block_bindings = settings.azure_max_block_bindings;
    config.block_binding_ttl =
        std::time::Duration::from_millis(settings.azure_block_binding_ttl_ms);
    let adapter = match cache {
        Some(cache) => AzureBlobAdapter::new(config, cache as Arc<dyn AzureCache>, origin)?,
        None => AzureBlobAdapter::origin_only(config, origin)?,
    };
    Ok(Arc::new(adapter))
}

/// The statically configured S3 origin keys, `None` when the environment
/// sets none and workload identity should be resolved.
fn static_s3_credentials(settings: &Settings) -> MainResult<Option<S3Credentials>> {
    if talon_backend::CredentialMode::select(
        settings.credentials_source.as_deref(),
        settings.s3_access_key.is_some() || settings.s3_secret_key.is_some(),
    )
    .map_err(invalid)?
        != talon_backend::CredentialMode::AkSk
    {
        return Ok(None);
    }
    match (&settings.s3_access_key, &settings.s3_secret_key) {
        (Some(access_key), Some(secret_key)) => Ok(Some(S3Credentials {
            access_key_id: access_key.clone(),
            secret_access_key: secret_key.clone(),
            session_token: settings.s3_session_token.clone(),
        })),
        (None, None) => Ok(None),
        _ => Err(invalid(
            "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set together",
        )),
    }
}

fn s3_adapter(
    settings: &Settings,
    origin: Arc<S3Backend>,
    cache: Option<Arc<BlockReader>>,
) -> MainResult<Arc<dyn GatewayAdapter>> {
    if settings.origin_auth == OriginAuthMode::TrustedPassthrough {
        return Err(invalid(
            "trusted-passthrough S3 routing is not available in this build",
        ));
    }
    let region = settings
        .s3_region
        .clone()
        .unwrap_or_else(|| "us-east-1".to_string());
    let mut config = if settings.incoming_path_style {
        S3AdapterConfig::path_style(
            settings
                .endpoint_suffix
                .clone()
                .unwrap_or_else(|| "localhost".to_string()),
        )
    } else {
        S3AdapterConfig::aws(&region)
    };
    if let Some(suffix) = &settings.endpoint_suffix {
        config.endpoint_suffix.clone_from(suffix);
    }
    config.region.clone_from(&region);
    config.block_size = settings.block_size;
    config.transfer_chunk_bytes = settings.transfer_chunk_bytes;
    config.default_route = settings.route;
    config.max_multipart_uploads = settings.s3_max_multipart_uploads;
    config.multipart_state_ttl = std::time::Duration::from_millis(settings.s3_multipart_ttl_ms);
    let adapter = match cache {
        Some(cache) => S3Adapter::new(config, cache as Arc<dyn S3Cache>, origin)?,
        None => S3Adapter::origin_only(config, origin)?,
    };
    Ok(Arc::new(adapter))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct S3IdentityFile {
    identities: Vec<S3IdentityConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct S3IdentityConfig {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
    principal: String,
    provider_account: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AzureIdentityFile {
    identities: Vec<AzureIdentityConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AzureIdentityConfig {
    account_key: String,
    principal: String,
    provider_account: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MtlsIdentityFile {
    identities: Vec<MtlsIdentityConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MtlsIdentityConfig {
    uri_san: String,
    principal: String,
    provider_account: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizationFile {
    grants: Vec<AuthorizationGrantConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizationGrantConfig {
    id: String,
    principal: String,
    protocol: String,
    provider_account: String,
    namespace: String,
    prefix: Option<String>,
    operations: Vec<String>,
}

/// Parse one auth configuration file, replacing serde's error — which can
/// echo file contents, and identity files hold secrets — with a stable
/// location-only message safe for logs and startup stderr.
fn parse_json<T: serde::de::DeserializeOwned>(bytes: &[u8], file: &'static str) -> MainResult<T> {
    serde_json::from_slice(bytes).map_err(|error| {
        invalid(format!(
            "{file} is invalid at line {} column {}",
            error.line(),
            error.column()
        ))
    })
}

fn build_s3_authenticator(
    bytes: &[u8],
    region: &str,
    max_clock_skew_ms: u64,
) -> MainResult<S3SigV4Authenticator> {
    let configured: S3IdentityFile = parse_json(bytes, "gateway S3 client identity file")?;
    let identities = configured
        .identities
        .into_iter()
        .map(|identity| S3ClientIdentity {
            access_key_id: identity.access_key_id,
            secret_access_key: identity.secret_access_key,
            session_token: identity.session_token,
            principal: AuthenticatedPrincipal::new(identity.principal, identity.provider_account),
        })
        .collect();
    Ok(S3SigV4Authenticator::new(
        region,
        identities,
        std::time::Duration::from_millis(max_clock_skew_ms),
    )?)
}

fn build_azure_authenticator(
    bytes: &[u8],
    account: &str,
    max_clock_skew_ms: u64,
    transport_https: bool,
) -> MainResult<AzureStorageAuthenticator> {
    let configured: AzureIdentityFile = parse_json(bytes, "gateway Azure client identity file")?;
    let identities = configured
        .identities
        .into_iter()
        .map(|identity| AzureClientIdentity {
            account_key: identity.account_key,
            principal: AuthenticatedPrincipal::new(identity.principal, identity.provider_account),
        })
        .collect();
    Ok(AzureStorageAuthenticator::new(
        account,
        identities,
        std::time::Duration::from_millis(max_clock_skew_ms),
        transport_https,
    )?)
}

fn build_authorization(bytes: &[u8]) -> MainResult<AuthorizationPolicy> {
    let configured: AuthorizationFile = parse_json(bytes, "gateway authorization file")?;
    let grants = configured
        .grants
        .into_iter()
        .map(|grant| {
            let protocol = match grant.protocol.as_str() {
                "s3" => ProviderProtocol::S3,
                "azure" => ProviderProtocol::Azure,
                _ => return Err(invalid("authorization grant protocol must be s3 or azure")),
            };
            let operations = grant
                .operations
                .into_iter()
                .map(|operation| match operation.as_str() {
                    "stat" => Ok(GatewayOperation::Stat),
                    "probe" => Ok(GatewayOperation::Probe),
                    "read" => Ok(GatewayOperation::Read),
                    "list" => Ok(GatewayOperation::List),
                    "write" => Ok(GatewayOperation::Write),
                    "delete" => Ok(GatewayOperation::Delete),
                    _ => Err(invalid("authorization grant operation is invalid")),
                })
                .collect::<MainResult<Vec<_>>>()?;
            Ok(AuthorizationGrant {
                id: grant.id,
                principal: grant.principal,
                protocol,
                provider_account: grant.provider_account,
                namespace: grant.namespace,
                prefix: grant.prefix,
                operations,
            })
        })
        .collect::<MainResult<Vec<_>>>()?;
    Ok(AuthorizationPolicy::new(grants)?)
}

type ApplyFn = Box<dyn FnMut(&[u8]) -> MainResult<()> + Send>;

/// One polled configuration file and the bytes behind the active state.
/// `file` is the bounded `file` label on the reload metric.
struct ReloadTarget {
    file: &'static str,
    path: PathBuf,
    last_applied: Vec<u8>,
    apply: ApplyFn,
}

impl ReloadTarget {
    /// Re-read the file and atomically swap the running configuration when
    /// its bytes changed. Unreadable or invalid contents retain the active
    /// configuration and keep counting as failures until the file is fixed.
    fn poll(&mut self, metrics: &GatewayMetrics) {
        let outcome = match std::fs::read(&self.path) {
            Ok(bytes) if bytes == self.last_applied => Ok("unchanged"),
            Ok(bytes) => (self.apply)(&bytes).map(|()| {
                self.last_applied = bytes;
                tracing::info!(file = self.file, "gateway auth configuration reloaded");
                "success"
            }),
            Err(error) => Err(error.into()),
        };
        let result = match outcome {
            Ok(result) => result,
            Err(error) => {
                // Safe to include: `parse_json` strips serde's content echoes
                // and the constructor errors are stable, so no file contents
                // (secrets) can reach this line.
                tracing::warn!(
                    file = self.file,
                    %error,
                    "gateway auth reload failed; retaining last valid configuration"
                );
                "failure"
            }
        };
        metrics.record_auth_reload(self.file, result);
    }
}

/// Install the configured identity and authorization files and return one
/// reload target per file so updates apply without a restart.
fn configure_auth(
    runtime: &Arc<GatewayRuntime>,
    settings: &Settings,
) -> MainResult<Vec<ReloadTarget>> {
    let mut targets = Vec::new();
    if let Some(path) = &settings.s3_client_identities_path {
        if settings.protocol != "s3" {
            return Err(invalid(
                "TALON_GATEWAY_S3_CLIENT_IDENTITIES_PATH requires the s3 protocol",
            ));
        }
        let region = settings
            .s3_region
            .clone()
            .unwrap_or_else(|| "us-east-1".to_string());
        let max_clock_skew_ms = settings.s3_max_clock_skew_ms;
        let bytes = std::fs::read(path)?;
        runtime.install_authentication(Arc::new(build_s3_authenticator(
            &bytes,
            &region,
            max_clock_skew_ms,
        )?));
        let reload_runtime = Arc::clone(runtime);
        targets.push(ReloadTarget {
            file: "s3_identities",
            path: path.clone(),
            last_applied: bytes,
            apply: Box::new(move |bytes| {
                let authenticator = build_s3_authenticator(bytes, &region, max_clock_skew_ms)?;
                reload_runtime.install_authentication(Arc::new(authenticator));
                Ok(())
            }),
        });
    }
    if let Some(path) = &settings.azure_client_identities_path {
        if settings.protocol != "azure" {
            return Err(invalid(
                "TALON_GATEWAY_AZURE_CLIENT_IDENTITIES_PATH requires the azure protocol",
            ));
        }
        let account = settings
            .azure_account
            .clone()
            .ok_or_else(|| invalid("TALON_GATEWAY_AZURE_ACCOUNT is required"))?;
        let max_clock_skew_ms = settings.azure_max_clock_skew_ms;
        let transport_https = settings.tls.is_some();
        let bytes = std::fs::read(path)?;
        runtime.install_authentication(Arc::new(build_azure_authenticator(
            &bytes,
            &account,
            max_clock_skew_ms,
            transport_https,
        )?));
        let reload_runtime = Arc::clone(runtime);
        targets.push(ReloadTarget {
            file: "azure_identities",
            path: path.clone(),
            last_applied: bytes,
            apply: Box::new(move |bytes| {
                let authenticator =
                    build_azure_authenticator(bytes, &account, max_clock_skew_ms, transport_https)?;
                reload_runtime.install_authentication(Arc::new(authenticator));
                Ok(())
            }),
        });
    }
    if let Some(path) = &settings.authorization_path {
        let bytes = std::fs::read(path)?;
        runtime.install_authorization(build_authorization(&bytes)?);
        let reload_runtime = Arc::clone(runtime);
        targets.push(ReloadTarget {
            file: "authorization",
            path: path.clone(),
            last_applied: bytes,
            apply: Box::new(move |bytes| {
                reload_runtime.install_authorization(build_authorization(bytes)?);
                Ok(())
            }),
        });
    }
    Ok(targets)
}

/// Poll every reload target on one shared interval for the process lifetime.
fn spawn_auth_reload(
    interval: std::time::Duration,
    metrics: GatewayMetrics,
    mut targets: Vec<ReloadTarget>,
) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Initial configuration was installed synchronously.
        ticker.tick().await;
        loop {
            ticker.tick().await;
            for target in &mut targets {
                target.poll(&metrics);
            }
        }
    });
}

/// Bridges origin credential refresh outcomes into the gateway registry.
struct OriginCredentialsObserver(GatewayMetrics);

impl CredentialsObserver for OriginCredentialsObserver {
    fn refresh_succeeded(&self, expires_at: Option<std::time::SystemTime>) {
        self.0.record_origin_credentials("refresh_success");
        let unix_seconds = expires_at
            .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0.0, |since_epoch| since_epoch.as_secs_f64());
        self.0.set_origin_credentials_expiry(unix_seconds);
    }

    fn refresh_failed(&self) {
        self.0.record_origin_credentials("refresh_failure");
    }
}

fn load_mtls_identities(
    path: &Path,
    ca_certificate_path: PathBuf,
    mode: GatewayClientAuthMode,
    trust_domain: String,
) -> MainResult<GatewayClientAuthConfig> {
    let configured: MtlsIdentityFile = serde_json::from_str(&std::fs::read_to_string(path)?)?;
    Ok(GatewayClientAuthConfig {
        ca_certificate_path,
        mode,
        trust_domain,
        identities: configured
            .identities
            .into_iter()
            .map(|identity| GatewayMtlsIdentity {
                uri_san: identity.uri_san,
                principal: AuthenticatedPrincipal::new(
                    identity.principal,
                    identity.provider_account,
                ),
            })
            .collect(),
    })
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[tokio::main]
async fn main() -> MainResult<()> {
    #[cfg(feature = "telemetry")]
    let _telemetry = talon_telemetry::export::init("talon-gateway")?;
    #[cfg(not(feature = "telemetry"))]
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    #[cfg(not(feature = "telemetry"))]
    talon_telemetry::Config::from_env()
        .and_then(talon_telemetry::configure)
        .map_err(std::io::Error::other)?;
    let result = run().await;
    #[cfg(feature = "telemetry")]
    let _ = tokio::task::spawn_blocking(move || _telemetry.shutdown()).await;
    result
}

async fn run() -> MainResult<()> {
    let settings = Settings::from_env()?;
    let metrics = GatewayMetrics::new();
    let credentials_observer: Arc<dyn CredentialsObserver> =
        Arc::new(OriginCredentialsObserver(metrics.clone()));
    let exchange_http: Arc<dyn talon_backend::HttpClient> = Arc::new(ReqwestClient::new());
    let cache = if let Some(address) = &settings.coordinator {
        let resolved_zone = talon_backend::resolve_zone().await;
        info!(
            zone = ?resolved_zone.zone,
            source = resolved_zone.source,
            zone_affinity = settings.zone_affinity,
            "deployment zone resolved"
        );
        Some(cache_reader(
            &settings,
            CoordinatorClient::new(address),
            resolved_zone.zone,
            &metrics,
        ))
    } else {
        None
    };
    let adapter = match settings.protocol.as_str() {
        "azure" => {
            if settings.origin_auth == OriginAuthMode::TrustedPassthrough {
                return Err(invalid(
                    "trusted-passthrough Azure routing is not available in this build",
                ));
            }
            let (origin, source) = prepare_azure_origin(&settings)?
                .build(
                    Arc::new(ReqwestClient::new()),
                    Arc::clone(&exchange_http),
                    Arc::clone(&credentials_observer),
                )
                .await
                .map_err(invalid)?;
            info!(source, "origin Azure credentials resolved");
            azure_adapter(&settings, Arc::new(origin), cache.clone())?
        }
        "s3" => {
            if settings.origin_auth == OriginAuthMode::TrustedPassthrough {
                return Err(invalid(
                    "trusted-passthrough S3 routing is not available in this build",
                ));
            }
            let (origin, source) = prepare_s3_origin(&settings)?
                .build(
                    Arc::new(ReqwestClient::new()),
                    Arc::clone(&exchange_http),
                    Arc::clone(&credentials_observer),
                )
                .await
                .map_err(invalid)?;
            info!(source, "origin S3 credentials resolved");
            s3_adapter(&settings, Arc::new(origin), cache.clone())?
        }
        _ => unreachable!("validated protocol"),
    };
    let runtime = Arc::new(GatewayRuntime::new_with_metrics(
        GatewayConfig {
            bind: settings.bind,
            mode: settings.mode,
            origin_auth: settings.origin_auth,
            max_body_bytes: settings.max_body_bytes,
            request_deadline: std::time::Duration::from_millis(settings.request_deadline_ms),
            ..GatewayConfig::default()
        },
        adapter,
        GatewaySecurity::default(),
        metrics,
    )?);
    let reload_targets = configure_auth(&runtime, &settings)?;
    if !reload_targets.is_empty() {
        spawn_auth_reload(
            std::time::Duration::from_millis(settings.auth_reload_ms),
            runtime.metrics().clone(),
            reload_targets,
        );
    }
    let listener = TcpListener::bind(settings.bind).await?;
    info!(
        bind = %settings.bind,
        protocol = %settings.protocol,
        mode = ?settings.mode,
        route = ?settings.route,
        "starting object-store gateway"
    );
    match settings.tls {
        Some(tls) => serve_tls(listener, runtime, tls, shutdown_signal())
            .await
            .map_err(Into::into),
        None => serve(listener, runtime, shutdown_signal())
            .await
            .map_err(Into::into),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::time::Duration;

    use async_trait::async_trait;
    use axum::body::Body;
    use axum::extract::Request;
    use axum::http::Method as HttpMethod;
    use reqwest::StatusCode;
    use talon_backend::sigv4::sign_request;
    use talon_backend::{AmzDate, HttpRequest, Method};
    use talon_core::{Backend, ObjectId};
    use talon_gateway::{GatewayAccess, GatewayRequestContext, GatewayResponse, GatewayTarget};
    use tempfile::TempDir;

    fn settings(values: &[(&str, &str)]) -> MainResult<Settings> {
        let values = values
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect::<HashMap<_, _>>();
        Settings::from_lookup(|name| values.get(name).cloned())
    }

    #[derive(Default)]
    struct OriginRequests(std::sync::Mutex<Vec<HttpRequest>>);

    #[async_trait]
    impl talon_backend::HttpClient for OriginRequests {
        async fn execute(
            &self,
            request: HttpRequest,
        ) -> Result<talon_backend::HttpResponse, String> {
            self.0.lock().unwrap().push(request);
            Ok(talon_backend::HttpResponse {
                status: 404,
                headers: vec![],
                body: Default::default(),
            })
        }
    }

    #[tokio::test]
    async fn gateway_s3_origin_preserves_endpoint_and_addressing_defaults() {
        use talon_core::BackendStore;
        for (endpoint, path_style, expected) in [
            (
                None,
                "true",
                "https://bucket.s3.us-east-1.amazonaws.com/key",
            ),
            (
                Some("http://minio:9000/prefix/"),
                "true",
                "http://minio:9000/prefix/bucket/key",
            ),
            (
                Some("https://objects.example/"),
                "false",
                "https://bucket.objects.example/key",
            ),
        ] {
            let mut values = vec![
                ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
                ("AWS_ACCESS_KEY_ID", "access"),
                ("AWS_SECRET_ACCESS_KEY", "secret"),
                ("TALON_GATEWAY_S3_ORIGIN_PATH_STYLE", path_style),
            ];
            if let Some(endpoint) = endpoint {
                values.push(("TALON_GATEWAY_S3_ENDPOINT", endpoint));
            }
            let configured = settings(&values).unwrap();
            let http = Arc::new(OriginRequests::default());
            let (origin, source) = prepare_s3_origin(&configured)
                .unwrap()
                .build(
                    http.clone(),
                    http.clone(),
                    Arc::new(talon_backend::NoopObserver),
                )
                .await
                .unwrap();
            assert_eq!(source, "aksk");
            let _ = origin
                .head(&ObjectId::new(Backend::S3, "bucket", "key"))
                .await;
            let requests = http.0.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].url, expected);
            assert!(requests[0]
                .headers
                .iter()
                .any(|(name, value)| name.eq_ignore_ascii_case("authorization")
                    && value.contains("/us-east-1/s3/aws4_request")));
        }
    }

    #[tokio::test]
    async fn gateway_azure_origin_preserves_suffix_emulator_and_fixed_sas() {
        use talon_core::BackendStore;
        for (endpoint, expected) in [
            (None, "https://account.blob.custom.example/bucket/key"),
            (
                Some("http://localhost:10000/prefix/"),
                "http://localhost:10000/prefix/account/bucket/key",
            ),
        ] {
            let mut values = vec![
                ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
                ("TALON_GATEWAY_PROTOCOL", "azure"),
                ("TALON_GATEWAY_AZURE_ACCOUNT", "account"),
                ("TALON_GATEWAY_ENDPOINT_SUFFIX", "blob.custom.example"),
                ("TALON_GATEWAY_AZURE_SAS", "?sv=fixture&sig=fixed"),
                ("TALON_ORIGIN_CREDENTIALS_SOURCE", "static"),
            ];
            if let Some(endpoint) = endpoint {
                values.push(("TALON_GATEWAY_AZURE_ENDPOINT", endpoint));
            }
            let configured = settings(&values).unwrap();
            let http = Arc::new(OriginRequests::default());
            let (origin, source) = prepare_azure_origin(&configured)
                .unwrap()
                .build(
                    http.clone(),
                    http.clone(),
                    Arc::new(talon_backend::NoopObserver),
                )
                .await
                .unwrap();
            assert_eq!(source, "static");
            let _ = origin
                .head(&ObjectId::new(Backend::Azure, "bucket", "key"))
                .await;
            let requests = http.0.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].url, format!("{expected}?sv=fixture&sig=fixed"));
        }
    }

    #[test]
    fn pod_iam_s3_compatible_broker_requires_explicit_gateway_endpoint() {
        for (csp, endpoint) in [
            ("ali", "s3.oss-cn-hangzhou.aliyuncs.com"),
            ("tc", "cos.ap-beijing.myqcloud.com"),
            ("hwc", "obs.cn-east-3.myhuaweicloud.com"),
        ] {
            let request =
                serde_json::json!({"credentialType":"iam","csp":csp,"region":"cn-hangzhou"})
                    .to_string();
            let mut values = vec![
                ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
                ("TALON_ORIGIN_CREDENTIALS_SOURCE", "broker"),
                ("TALON_CREDENTIAL_BROKER_REQUEST", request.as_str()),
            ];
            let failure = settings(&values).err().expect("missing endpoint must fail");
            assert!(failure.to_string().contains("TALON_GATEWAY_S3_ENDPOINT"));
            values.push(("TALON_GATEWAY_S3_ENDPOINT", endpoint));
            assert!(settings(&values).is_ok());
        }
    }

    #[test]
    fn defaults_are_loopback_bounded_and_cache_routed() {
        let settings = settings(&[("TALON_COORDINATOR_ADDR", "coordinator:7411")]).unwrap();
        assert_eq!(settings.protocol, "s3");
        assert!(settings.bind.ip().is_loopback());
        assert_eq!(settings.mode, GatewayMode::Development);
        assert_eq!(settings.origin_auth, OriginAuthMode::Service);
        assert_eq!(settings.route, GatewayRoute::Cache);
        assert!(!settings.incoming_path_style);
        assert!(settings.tls.is_none());
        assert!(settings.s3_client_identities_path.is_none());
        assert!(settings.s3_origin_path_style);
        assert_eq!(settings.s3_max_clock_skew_ms, 900_000);
        assert_eq!(settings.s3_max_multipart_uploads, 1024);
        assert_eq!(settings.s3_multipart_ttl_ms, 86_400_000);
        assert!(settings.authorization_path.is_none());
        assert_eq!(settings.auth_reload_ms, 5000);
        assert!(settings.azure_client_identities_path.is_none());
        assert_eq!(settings.azure_max_clock_skew_ms, 900_000);
        assert_eq!(settings.azure_max_block_bindings, 1024);
        assert_eq!(settings.azure_block_binding_ttl_ms, 86_400_000);
        assert_eq!(settings.max_body_bytes, 16 * 1024 * 1024);
        assert_eq!(settings.request_deadline_ms, 30_000);
    }

    #[test]
    fn body_and_deadline_limits_are_configurable() {
        let configured = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_MAX_BODY_BYTES", "536870912"),
            ("TALON_GATEWAY_REQUEST_DEADLINE_MS", "300000"),
        ])
        .unwrap();
        assert_eq!(configured.max_body_bytes, 512 * 1024 * 1024);
        assert_eq!(configured.request_deadline_ms, 300_000);
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_MAX_BODY_BYTES", "not-a-number"),
        ])
        .is_err());
    }

    #[test]
    fn rejects_bad_modes_protocols_and_booleans() {
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PROTOCOL", "gcs"),
        ])
        .is_err());
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_ORIGIN_AUTH", "forward"),
        ])
        .is_err());
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_MODE", "unsafe"),
        ])
        .is_err());
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PATH_STYLE", "maybe"),
        ])
        .is_err());
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_S3_ORIGIN_PATH_STYLE", "maybe"),
        ])
        .is_err());
    }

    #[test]
    fn trusted_passthrough_configuration_is_bounded_and_fail_closed() {
        let trusted = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_ORIGIN_AUTH", "trusted-passthrough"),
        ])
        .unwrap();
        assert_eq!(trusted.origin_auth, OriginAuthMode::TrustedPassthrough);
        assert!(s3_adapter(&trusted, test_s3_backend(), Some(test_cache(&trusted))).is_err());

        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_ORIGIN_AUTH", "trusted-passthrough"),
            ("TALON_GATEWAY_MODE", "production"),
        ])
        .is_err());
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_ORIGIN_AUTH", "trusted-passthrough"),
            ("TALON_GATEWAY_BIND", "0.0.0.0:8080"),
        ])
        .is_err());
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_ORIGIN_AUTH", "trusted-passthrough"),
            ("TALON_GATEWAY_AUTHORIZATION_PATH", "/policy.json"),
        ])
        .is_err());
    }

    #[test]
    fn only_cache_routes_require_a_coordinator() {
        let origin = settings(&[("TALON_GATEWAY_ROUTE", "origin")]).unwrap();
        assert!(origin.coordinator.is_none());
        assert!(s3_adapter(&origin, test_s3_backend(), None).is_ok());
        for route in ["cache", "cache-only"] {
            assert!(settings(&[("TALON_GATEWAY_ROUTE", route)]).is_err());
        }
    }

    #[derive(Default)]
    struct ReadOrigin(std::sync::Mutex<Vec<HttpRequest>>);

    #[async_trait]
    impl talon_backend::HttpClient for ReadOrigin {
        async fn execute(
            &self,
            request: HttpRequest,
        ) -> Result<talon_backend::HttpResponse, String> {
            let body = match request.method {
                Method::Head => "",
                Method::Get if request.url.contains('?') => "<List/>",
                Method::Get => "data",
                method => panic!("unexpected origin request: {method:?}"),
            };
            self.0.lock().unwrap().push(request);
            Ok(talon_backend::HttpResponse {
                status: 200,
                headers: vec![
                    (
                        "content-length".into(),
                        if body.is_empty() { 4 } else { body.len() }.to_string(),
                    ),
                    ("etag".into(), "\"fixture\"".into()),
                ],
                body: bytes::Bytes::from_static(body.as_bytes()),
            })
        }
    }

    struct ProviderFixture {
        app: axum::Router,
        http: Arc<ReadOrigin>,
        object: &'static str,
        list: &'static str,
    }

    impl ProviderFixture {
        fn new(protocol: &str, coordinator: Option<(&str, Arc<BlockReader>)>) -> Self {
            let mut env = vec![
                ("TALON_GATEWAY_PROTOCOL", protocol),
                ("TALON_GATEWAY_PATH_STYLE", "true"),
                ("TALON_GATEWAY_AZURE_ACCOUNT", "acct"),
                (
                    "TALON_GATEWAY_ROUTE",
                    if coordinator.is_some() {
                        "cache-only"
                    } else {
                        "origin"
                    },
                ),
            ];
            if let Some((address, _)) = &coordinator {
                env.push(("TALON_COORDINATOR_ADDR", address));
            }
            let settings = settings(&env).unwrap();
            let cache = coordinator.map(|(_, cache)| cache);
            let http = Arc::new(ReadOrigin::default());
            let (adapter, object, list) = if protocol == "azure" {
                let origin = AzureBackend::with_shared_key(
                    talon_backend::AzureConfig::new("acct"),
                    "c2VjcmV0",
                    http.clone(),
                );
                (
                    azure_adapter(&settings, Arc::new(origin), cache).unwrap(),
                    "/acct/container/blob",
                    "/acct/container?restype=container&comp=list",
                )
            } else {
                let origin = S3Backend::new(
                    talon_backend::S3Config::aws("us-east-1"),
                    S3Credentials {
                        access_key_id: "AKIDTEST".into(),
                        secret_access_key: "secret".into(),
                        session_token: None,
                    },
                    http.clone(),
                );
                (
                    s3_adapter(&settings, Arc::new(origin), cache).unwrap(),
                    "/bucket/key",
                    "/bucket?list-type=2",
                )
            };
            let runtime = GatewayRuntime::new(
                GatewayConfig::default(),
                adapter,
                GatewaySecurity::default(),
            )
            .unwrap();
            Self {
                app: talon_gateway::gateway_router(Arc::new(runtime)),
                http,
                object,
                list,
            }
        }

        async fn request(&self, method: HttpMethod, uri: &str) -> (StatusCode, bytes::Bytes) {
            use tower::ServiceExt;

            let request = Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            let response = self.app.clone().oneshot(request).await.unwrap();
            (
                response.status(),
                axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap(),
            )
        }

        async fn assert_origin_head_and_list(&self) {
            assert_eq!(
                self.request(HttpMethod::HEAD, self.object).await.0,
                StatusCode::OK
            );
            assert_eq!(
                self.request(HttpMethod::GET, self.list).await,
                (StatusCode::OK, bytes::Bytes::from_static(b"<List/>"))
            );
            let calls = self.http.0.lock().unwrap();
            assert_eq!(calls[calls.len() - 2].method, Method::Head);
            assert_eq!(calls[calls.len() - 1].method, Method::Get);
        }
    }

    async fn membership_query(socket: &mut tokio::net::TcpStream) -> u32 {
        let (frame, payload) = talon_transport::read_frame(socket, Duration::from_secs(5))
            .await
            .unwrap();
        let (_, message) =
            talon_transport::decode(&[frame.encode().as_slice(), &payload].concat()).unwrap();
        assert_eq!(message, talon_transport::ControlMessage::MembershipQuery {});
        frame.request_id
    }

    async fn publish_membership(socket: &mut tokio::net::TcpStream, id: u32, local: Option<&str>) {
        use talon_core::worker_membership::{
            DiscoveredWorker, InstanceState, MemberRegistry, WorkerDiscovery, WorkerMember,
        };
        use tokio::io::AsyncWriteExt;

        let mut workers = Vec::new();
        for (zone, address) in [("remote", "127.0.0.1:1")]
            .into_iter()
            .chain(local.map(|address| ("local", address)))
        {
            workers.push(DiscoveredWorker {
                member: WorkerMember {
                    worker_id: zone.into(),
                    zone: Some(zone.into()),
                    retired: false,
                },
                state: InstanceState::Serving {
                    instance_id: zone.into(),
                    address: address.into(),
                },
            });
        }
        let registry = MemberRegistry {
            format_version: 1,
            members: workers.iter().map(|worker| worker.member.clone()).collect(),
        };
        let message = talon_transport::ControlMessage::MembershipList {
            view: WorkerDiscovery {
                topology_token: registry.topology_token(),
                state_token: u64::from(local.is_some()),
                valid_for_ms: 100,
                workers,
            },
        };
        socket
            .write_all(&talon_transport::encode(id, &message).unwrap())
            .await
            .unwrap();
    }

    async fn accept_with_timeout(listener: &TcpListener) -> tokio::net::TcpStream {
        tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap()
            .0
    }

    #[tokio::test]
    async fn cache_only_admission_tracks_published_local_workers_through_disconnect() {
        use tokio::io::AsyncWriteExt;

        let coordinator = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = coordinator.local_addr().unwrap().to_string();
        let worker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let worker_address = worker.local_addr().unwrap().to_string();
        let serve_worker = tokio::spawn(async move {
            loop {
                let (mut socket, _) = worker.accept().await.unwrap();
                tokio::spawn(async move {
                    while let Ok((request, _)) =
                        talon_transport::read_frame(&mut socket, Duration::from_secs(5)).await
                    {
                        socket
                            .write_all(&talon_transport::response_header_ok(request.request_id, 4))
                            .await
                            .unwrap();
                        socket.write_all(b"body").await.unwrap();
                    }
                });
            }
        });
        let cache = Arc::new(
            BlockReader::new(
                CoordinatorClient::new(&address),
                Arc::new(PlacementCache::new(100)),
                1,
            )
            .with_zone_affinity(
                Some("local".into()),
                true,
                Arc::new(ZoneReadMetrics(GatewayMetrics::new())),
            ),
        );
        let providers = ["s3", "azure"]
            .map(|protocol| ProviderFixture::new(protocol, Some((&address, cache.clone()))));
        let mut socket = accept_with_timeout(&coordinator).await;
        let query = membership_query(&mut socket).await;
        publish_membership(&mut socket, query, None).await;
        let query = membership_query(&mut socket).await;
        for provider in &providers {
            assert_eq!(
                provider.request(HttpMethod::GET, "/readyz").await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(
                provider.request(HttpMethod::GET, provider.object).await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
            assert!(provider.http.0.lock().unwrap().is_empty());
            provider.assert_origin_head_and_list().await;
        }

        publish_membership(&mut socket, query, Some(&worker_address)).await;
        membership_query(&mut socket).await;
        for provider in &providers {
            assert_eq!(
                provider.request(HttpMethod::GET, "/readyz").await.0,
                StatusCode::OK
            );
        }
        // Fail the reused connection and the fresh retry. Receiving the next
        // query proves discovery completed a failed refresh.
        drop(socket);
        let mut retry = accept_with_timeout(&coordinator).await;
        membership_query(&mut retry).await;
        drop(retry);
        let mut socket = accept_with_timeout(&coordinator).await;
        let query = membership_query(&mut socket).await;
        for provider in &providers {
            assert_eq!(
                provider.request(HttpMethod::GET, "/readyz").await.0,
                StatusCode::OK
            );
            assert_eq!(
                provider.request(HttpMethod::GET, provider.object).await,
                (StatusCode::OK, bytes::Bytes::from_static(b"body"))
            );
        }

        publish_membership(&mut socket, query, None).await;
        let query = membership_query(&mut socket).await;
        for provider in &providers {
            assert_eq!(
                provider.request(HttpMethod::GET, "/readyz").await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(
                provider.request(HttpMethod::GET, provider.object).await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
            provider.assert_origin_head_and_list().await;
        }
        publish_membership(&mut socket, query, Some(&worker_address)).await;
        membership_query(&mut socket).await;
        for provider in &providers {
            assert_eq!(
                provider.request(HttpMethod::GET, "/readyz").await.0,
                StatusCode::OK
            );
            assert_eq!(
                provider.request(HttpMethod::GET, provider.object).await,
                (StatusCode::OK, bytes::Bytes::from_static(b"body"))
            );
        }
        serve_worker.abort();
    }

    #[tokio::test]
    async fn origin_only_gateways_execute_provider_requests_without_a_coordinator() {
        for protocol in ["s3", "azure"] {
            let provider = ProviderFixture::new(protocol, None);
            assert_eq!(
                provider.request(HttpMethod::GET, "/readyz").await.0,
                StatusCode::OK
            );
            provider.assert_origin_head_and_list().await;
            assert_eq!(
                provider.request(HttpMethod::GET, provider.object).await,
                (StatusCode::OK, bytes::Bytes::from_static(b"data"))
            );
            assert_eq!(provider.http.0.lock().unwrap().len(), 4);
        }
    }

    fn test_cache(settings: &Settings) -> Arc<BlockReader> {
        Arc::new(BlockReader::new(
            CoordinatorClient::new(settings.coordinator.as_deref().unwrap()),
            Arc::new(PlacementCache::new(settings.placement_ttl_ms)),
            1,
        ))
    }

    fn test_s3_backend() -> Arc<S3Backend> {
        Arc::new(S3Backend::new(
            talon_backend::S3Config::aws("us-east-1"),
            S3Credentials {
                access_key_id: "AKIDTEST".into(),
                secret_access_key: "secret".into(),
                session_token: None,
            },
            Arc::new(ReqwestClient::new()),
        ))
    }

    #[test]
    fn legacy_fixed_sas_remains_accepted() {
        for selector in [None, Some("auto"), Some("static")] {
            let mut env = vec![
                ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
                ("TALON_GATEWAY_PROTOCOL", "azure"),
                ("TALON_GATEWAY_AZURE_ACCOUNT", "fixtureaccount"),
                ("TALON_GATEWAY_AZURE_SAS", "?sv=fixture&sig=fixed-sas"),
            ];
            if let Some(selector) = selector {
                env.push(("TALON_ORIGIN_CREDENTIALS_SOURCE", selector));
            }
            let configured = settings(&env).unwrap();
            assert!(azure_static_auth(&configured).unwrap().is_none());
        }
    }

    #[test]
    fn iam_selection_overrides_static_gateway_credentials() {
        let s3 = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_ORIGIN_CREDENTIALS_SOURCE", "iam"),
            ("AWS_ACCESS_KEY_ID", "incomplete-static"),
        ])
        .unwrap();
        assert!(static_s3_credentials(&s3).unwrap().is_none());
        let azure = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PROTOCOL", "azure"),
            ("TALON_GATEWAY_AZURE_ACCOUNT", "fixtureaccount"),
            ("TALON_ORIGIN_CREDENTIALS_SOURCE", "iam"),
            ("TALON_GATEWAY_AZURE_SHARED_KEY", "unused-key"),
            ("TALON_GATEWAY_AZURE_SAS", "unused-sas"),
        ])
        .unwrap();
        assert!(azure_static_auth(&azure).unwrap().is_none());
    }

    #[test]
    fn managed_identity_selection_overrides_static_azure_auth() {
        let azure = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PROTOCOL", "azure"),
            ("TALON_GATEWAY_AZURE_ACCOUNT", "fixtureaccount"),
            ("TALON_ORIGIN_CREDENTIALS_SOURCE", "azure-managed-identity"),
            ("TALON_GATEWAY_AZURE_SHARED_KEY", "unused-key"),
            ("TALON_GATEWAY_AZURE_SAS", "unused-sas"),
        ])
        .unwrap();
        assert!(azure_static_auth(&azure).unwrap().is_none());
    }

    #[test]
    fn instance_profile_selection_ignores_incomplete_static_keys() {
        let s3 = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_ORIGIN_CREDENTIALS_SOURCE", "aws-instance-profile"),
            ("AWS_ACCESS_KEY_ID", "incomplete-static"),
        ])
        .unwrap();
        assert!(static_s3_credentials(&s3).unwrap().is_none());
    }

    #[test]
    fn broker_selection_overrides_static_gateway_credentials() {
        let s3 = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_ORIGIN_CREDENTIALS_SOURCE", "broker"),
            ("AWS_ACCESS_KEY_ID", "incomplete-static"),
        ])
        .unwrap();
        assert!(static_s3_credentials(&s3).unwrap().is_none());
        let azure = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PROTOCOL", "azure"),
            ("TALON_GATEWAY_AZURE_ACCOUNT", "account"),
            ("TALON_ORIGIN_CREDENTIALS_SOURCE", "broker"),
            ("TALON_GATEWAY_AZURE_SHARED_KEY", "static-key"),
            ("TALON_GATEWAY_AZURE_SAS", "static-sas"),
        ])
        .unwrap();
        assert!(azure_static_auth(&azure).unwrap().is_none());
    }

    #[test]
    fn provider_credentials_are_required_and_mutually_exclusive() {
        // No static keys means workload identity must resolve at startup.
        let s3 = settings(&[("TALON_COORDINATOR_ADDR", "coordinator:7411")]).unwrap();
        assert!(static_s3_credentials(&s3).unwrap().is_none());
        // Half a static key pair is a configuration error, not auto-detection.
        let half = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("AWS_ACCESS_KEY_ID", "AKIDONLY"),
        ])
        .unwrap();
        assert!(static_s3_credentials(&half).is_err());

        let azure = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PROTOCOL", "azure"),
            ("TALON_GATEWAY_AZURE_ACCOUNT", "account"),
        ])
        .unwrap();
        assert!(azure_static_auth(&azure).unwrap().is_none());

        let no_account = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PROTOCOL", "azure"),
        ])
        .unwrap();
        assert!(azure_adapter(
            &no_account,
            Arc::new(AzureBackend::with_credentials(
                talon_backend::AzureConfig::new("account"),
                talon_backend::AzureCredentials::SharedKey("c2VjcmV0".into()),
                Arc::new(ReqwestClient::new())
            )),
            Some(test_cache(&no_account))
        )
        .is_err());

        let both = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PROTOCOL", "azure"),
            ("TALON_GATEWAY_AZURE_ACCOUNT", "account"),
            ("TALON_GATEWAY_AZURE_SHARED_KEY", "key"),
            ("TALON_GATEWAY_AZURE_SAS", "sas"),
        ])
        .unwrap();
        assert!(azure_static_auth(&both).is_err());
    }

    #[test]
    fn tls_paths_are_all_or_none_and_bounds_are_parsed() {
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_TLS_CERT_PATH", "/tls/cert.pem"),
        ])
        .is_err());

        let settings = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_TLS_CERT_PATH", "/tls/cert.pem"),
            ("TALON_GATEWAY_TLS_KEY_PATH", "/tls/key.pem"),
            ("TALON_GATEWAY_TLS_RELOAD_MS", "250"),
            ("TALON_GATEWAY_TLS_HANDSHAKE_TIMEOUT_MS", "900"),
            ("TALON_GATEWAY_TLS_MAX_HANDSHAKES", "32"),
        ])
        .unwrap();
        let tls = settings.tls.unwrap();
        assert_eq!(tls.certificate_path, std::path::Path::new("/tls/cert.pem"));
        assert_eq!(tls.reload_interval, std::time::Duration::from_millis(250));
        assert_eq!(tls.handshake_timeout, std::time::Duration::from_millis(900));
        assert_eq!(tls.max_concurrent_handshakes, 32);
        assert!(tls.client_auth.is_none());
        assert!(!format!("{tls:?}").contains("/tls/key.pem"));
    }

    #[test]
    fn mtls_settings_are_grouped_and_load_explicit_identity_mappings() {
        let temp = TempDir::new().unwrap();
        let identities = temp.path().join("mtls-identities.json");
        std::fs::write(
            &identities,
            r#"{
                "identities": [{
                    "uri_san": "spiffe://cluster.example/talon/cluster-a/worker/worker-1",
                    "principal": "worker-reader",
                    "provider_account": "account-a"
                }]
            }"#,
        )
        .unwrap();
        let identity_path = identities.to_str().unwrap();
        let configured = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_TLS_CERT_PATH", "/tls/cert.pem"),
            ("TALON_GATEWAY_TLS_KEY_PATH", "/tls/key.pem"),
            ("TALON_GATEWAY_TLS_CLIENT_AUTH", "required"),
            ("TALON_GATEWAY_TLS_CLIENT_CA_PATH", "/tls/client-ca.pem"),
            ("TALON_GATEWAY_TLS_TRUST_DOMAIN", "cluster.example"),
            ("TALON_GATEWAY_MTLS_IDENTITIES_PATH", identity_path),
        ])
        .unwrap();
        let client_auth = configured.tls.unwrap().client_auth.unwrap();
        assert_eq!(client_auth.mode, GatewayClientAuthMode::Required);
        assert_eq!(client_auth.trust_domain, "cluster.example");
        assert_eq!(client_auth.identities.len(), 1);
        assert_eq!(client_auth.identities[0].principal.id, "worker-reader");

        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_TLS_CLIENT_AUTH", "optional"),
            ("TALON_GATEWAY_TLS_CLIENT_CA_PATH", "/tls/client-ca.pem"),
        ])
        .is_err());
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_TLS_CLIENT_CA_PATH", "/tls/client-ca.pem"),
        ])
        .is_err());
    }

    #[test]
    fn loads_separate_client_identity_and_authorization_files() {
        let temp = TempDir::new().unwrap();
        let identities = temp.path().join("identities.json");
        let azure_identities = temp.path().join("azure-identities.json");
        let authorization = temp.path().join("authorization.json");
        std::fs::write(
            &identities,
            r#"{
                "identities": [{
                    "access_key_id": "client-key",
                    "secret_access_key": "client-secret",
                    "principal": "reader",
                    "provider_account": "tenant-a"
                }]
            }"#,
        )
        .unwrap();
        std::fs::write(
            &azure_identities,
            r#"{
                "identities": [{
                    "account_key": "MDEyMzQ1Njc4OWFiY2RlZg==",
                    "principal": "azure-reader",
                    "provider_account": "account-a"
                }]
            }"#,
        )
        .unwrap();
        std::fs::write(
            &authorization,
            r#"{
                "grants": [{
                    "id": "tenant-read",
                    "principal": "reader",
                    "protocol": "s3",
                    "provider_account": "tenant-a",
                    "namespace": "bucket-a",
                    "prefix": "datasets/",
                    "operations": ["stat", "read", "list"]
                }]
            }"#,
        )
        .unwrap();

        let read = |path: &std::path::Path| std::fs::read(path).unwrap();
        assert!(build_s3_authenticator(&read(&identities), "us-east-1", 900_000).is_ok());
        assert!(
            build_azure_authenticator(&read(&azure_identities), "account-a", 900_000, true).is_ok()
        );
        assert!(build_authorization(&read(&authorization)).is_ok());
    }

    #[test]
    fn invalid_auth_files_never_echo_contents_in_errors() {
        let leaked = br#"{"identities": ["hunter2-super-secret"]}"#;
        // The authenticators deliberately lack Debug, so unwrap the Err side.
        let error = build_s3_authenticator(leaked, "us-east-1", 900_000)
            .err()
            .unwrap()
            .to_string();
        assert!(!error.contains("hunter2-super-secret"));
        assert!(error.contains("line 1"));
        let error = build_azure_authenticator(leaked, "account-a", 900_000, true)
            .err()
            .unwrap()
            .to_string();
        assert!(!error.contains("hunter2-super-secret"));
        let error = build_authorization(br#"{"grants": ["grant-blob"]}"#)
            .unwrap_err()
            .to_string();
        assert!(!error.contains("grant-blob"));
    }

    #[test]
    fn empty_identity_lists_are_rejected_and_empty_grants_deny_all() {
        assert!(build_s3_authenticator(br#"{"identities": []}"#, "us-east-1", 900_000).is_err());
        assert!(
            build_azure_authenticator(br#"{"identities": []}"#, "account-a", 900_000, true)
                .is_err()
        );
        assert!(build_authorization(br#"{"grants": []}"#).is_ok());
    }

    #[test]
    fn auth_reload_interval_is_configurable_and_never_zero() {
        let configured = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_AUTH_RELOAD_MS", "250"),
        ])
        .unwrap();
        assert_eq!(configured.auth_reload_ms, 250);
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_AUTH_RELOAD_MS", "0"),
        ])
        .is_err());
        assert!(settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_AUTH_RELOAD_MS", "soon"),
        ])
        .is_err());
    }

    struct StubAdapter;

    #[async_trait]
    impl GatewayAdapter for StubAdapter {
        fn protocol(&self) -> ProviderProtocol {
            ProviderProtocol::S3
        }

        fn access(
            &self,
            _request: &Request,
            _context: &GatewayRequestContext,
        ) -> Result<GatewayAccess, Box<GatewayResponse>> {
            Ok(GatewayAccess {
                operation: GatewayOperation::Read,
                provider_account: Some("account-a".into()),
                target: GatewayTarget::Object(ObjectId::new(
                    Backend::S3,
                    "bucket-a",
                    "tenant/object",
                )),
                additional: Vec::new(),
            })
        }

        async fn handle(
            &self,
            _request: Request,
            _context: GatewayRequestContext,
        ) -> GatewayResponse {
            GatewayResponse::new(
                axum::response::Response::new(Body::empty()),
                GatewayOperation::Read,
            )
        }
    }

    fn identity_json(access_key: &str) -> String {
        format!(
            r#"{{"identities": [{{
                "access_key_id": "{access_key}",
                "secret_access_key": "secret-of-{access_key}",
                "principal": "reader",
                "provider_account": "account-a"
            }}]}}"#
        )
    }

    const READER_GRANTS: &str = r#"{"grants": [{
        "id": "reader-tenant",
        "principal": "reader",
        "protocol": "s3",
        "provider_account": "account-a",
        "namespace": "bucket-a",
        "prefix": "tenant/",
        "operations": ["read"]
    }]}"#;

    fn dev_runtime(bind: SocketAddr) -> Arc<GatewayRuntime> {
        Arc::new(
            GatewayRuntime::new(
                GatewayConfig {
                    bind,
                    mode: GatewayMode::Development,
                    ..GatewayConfig::default()
                },
                Arc::new(StubAdapter),
                GatewaySecurity::default(),
            )
            .unwrap(),
        )
    }

    /// Gateway served over loopback with reload targets built exactly like
    /// production `main`, plus deterministic manual polling.
    struct LiveGateway {
        temp: TempDir,
        runtime: Arc<GatewayRuntime>,
        targets: Vec<ReloadTarget>,
        address: SocketAddr,
        shutdown: tokio::sync::oneshot::Sender<()>,
        server: tokio::task::JoinHandle<std::io::Result<()>>,
    }

    impl LiveGateway {
        async fn start() -> Self {
            let temp = TempDir::new().unwrap();
            let identities = temp.path().join("identities.json");
            let authorization = temp.path().join("authorization.json");
            std::fs::write(&identities, identity_json("key-one")).unwrap();
            std::fs::write(&authorization, READER_GRANTS).unwrap();
            let configured = settings(&[
                ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
                (
                    "TALON_GATEWAY_S3_CLIENT_IDENTITIES_PATH",
                    identities.to_str().unwrap(),
                ),
                (
                    "TALON_GATEWAY_AUTHORIZATION_PATH",
                    authorization.to_str().unwrap(),
                ),
            ])
            .unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let runtime = dev_runtime(address);
            let targets = configure_auth(&runtime, &configured).unwrap();
            let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
            let server_runtime = Arc::clone(&runtime);
            let server = tokio::spawn(async move {
                serve(listener, server_runtime, async move {
                    let _ = shutdown_rx.await;
                })
                .await
            });
            Self {
                temp,
                runtime,
                targets,
                address,
                shutdown,
                server,
            }
        }

        fn identities_path(&self) -> PathBuf {
            self.temp.path().join("identities.json")
        }

        fn authorization_path(&self) -> PathBuf {
            self.temp.path().join("authorization.json")
        }

        fn poll(&mut self) {
            let metrics = self.runtime.metrics().clone();
            for target in &mut self.targets {
                target.poll(&metrics);
            }
        }

        async fn stop(self) {
            self.shutdown.send(()).unwrap();
            self.server.await.unwrap().unwrap();
        }
    }

    async fn signed_status(address: SocketAddr, access_key: &str, secret_key: &str) -> StatusCode {
        let url = format!("http://{address}/tenant/object");
        let mut outgoing = HttpRequest::new(Method::Get, url.clone(), Vec::new());
        sign_request(
            &mut outgoing,
            &S3Credentials {
                access_key_id: access_key.into(),
                secret_access_key: secret_key.into(),
                session_token: None,
            },
            "us-east-1",
            "s3",
            &AmzDate::from_system_time(std::time::SystemTime::now()),
        );
        let mut request = reqwest::Client::new().get(&url);
        for (name, value) in outgoing.headers {
            if name.eq_ignore_ascii_case("host") {
                continue; // reqwest derives the identical value from the URL
            }
            request = request.header(&name, &value);
        }
        request.send().await.unwrap().status()
    }

    fn reload_count(metrics: &GatewayMetrics, file: &str, result: &str) -> u64 {
        let file = format!("file=\"{file}\"");
        let result = format!("result=\"{result}\"");
        metrics
            .render()
            .lines()
            .find(|line| {
                line.starts_with("talon_gateway_auth_reload_polls_total")
                    && line.contains(&file)
                    && line.contains(&result)
            })
            .and_then(|line| line.rsplit(' ').next()?.parse().ok())
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn reload_applies_new_identities_and_rejects_removed_ones() {
        let mut gateway = LiveGateway::start().await;
        spawn_auth_reload(
            Duration::from_millis(20),
            gateway.runtime.metrics().clone(),
            std::mem::take(&mut gateway.targets),
        );
        assert_eq!(
            signed_status(gateway.address, "key-one", "secret-of-key-one").await,
            StatusCode::OK
        );

        std::fs::write(gateway.identities_path(), identity_json("key-two")).unwrap();
        let metrics = gateway.runtime.metrics().clone();
        tokio::time::timeout(Duration::from_secs(5), async {
            while reload_count(&metrics, "s3_identities", "success") == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("identity reload must be applied and counted");

        assert_eq!(
            signed_status(gateway.address, "key-two", "secret-of-key-two").await,
            StatusCode::OK
        );
        assert_eq!(
            signed_status(gateway.address, "key-one", "secret-of-key-one").await,
            StatusCode::FORBIDDEN
        );
        gateway.stop().await;
    }

    #[tokio::test]
    async fn invalid_reload_retains_last_good_and_counts_failures() {
        let mut gateway = LiveGateway::start().await;
        std::fs::write(gateway.identities_path(), "not json").unwrap();
        gateway.poll();
        assert_eq!(
            reload_count(gateway.runtime.metrics(), "s3_identities", "failure"),
            1
        );
        assert_eq!(
            signed_status(gateway.address, "key-one", "secret-of-key-one").await,
            StatusCode::OK
        );

        // An empty identity list is invalid configuration, not deny-all.
        std::fs::write(gateway.identities_path(), r#"{"identities": []}"#).unwrap();
        gateway.poll();
        assert_eq!(
            reload_count(gateway.runtime.metrics(), "s3_identities", "failure"),
            2
        );
        assert_eq!(
            signed_status(gateway.address, "key-one", "secret-of-key-one").await,
            StatusCode::OK
        );

        // A vanished file is a failure that keeps the last-good configuration.
        std::fs::remove_file(gateway.identities_path()).unwrap();
        gateway.poll();
        assert_eq!(
            reload_count(gateway.runtime.metrics(), "s3_identities", "failure"),
            3
        );

        // Restoring the previously applied bytes reads as unchanged.
        std::fs::write(gateway.identities_path(), identity_json("key-one")).unwrap();
        gateway.poll();
        assert_eq!(
            reload_count(gateway.runtime.metrics(), "s3_identities", "unchanged"),
            1
        );
        assert_eq!(
            reload_count(gateway.runtime.metrics(), "s3_identities", "failure"),
            3
        );
        assert_eq!(
            signed_status(gateway.address, "key-one", "secret-of-key-one").await,
            StatusCode::OK
        );
        gateway.stop().await;
    }

    #[test]
    fn azure_identity_reload_target_swaps_and_retains() {
        let temp = TempDir::new().unwrap();
        let identities = temp.path().join("azure-identities.json");
        let azure_identity = |account_key: &str| {
            format!(
                r#"{{"identities": [{{
                    "account_key": "{account_key}",
                    "principal": "azure-reader",
                    "provider_account": "account-a"
                }}]}}"#
            )
        };
        std::fs::write(&identities, azure_identity("MDEyMzQ1Njc4OWFiY2RlZg==")).unwrap();
        let configured = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PROTOCOL", "azure"),
            ("TALON_GATEWAY_AZURE_ACCOUNT", "account-a"),
            (
                "TALON_GATEWAY_AZURE_CLIENT_IDENTITIES_PATH",
                identities.to_str().unwrap(),
            ),
        ])
        .unwrap();
        let runtime = dev_runtime("127.0.0.1:0".parse().unwrap());
        let mut targets = configure_auth(&runtime, &configured).unwrap();
        assert_eq!(targets.len(), 1);
        let metrics = runtime.metrics().clone();

        targets[0].poll(&metrics);
        assert_eq!(reload_count(&metrics, "azure_identities", "unchanged"), 1);

        std::fs::write(&identities, azure_identity("YWJjZGVmMDEyMzQ1Njc4OQ==")).unwrap();
        targets[0].poll(&metrics);
        assert_eq!(reload_count(&metrics, "azure_identities", "success"), 1);

        std::fs::write(&identities, "not json").unwrap();
        targets[0].poll(&metrics);
        assert_eq!(reload_count(&metrics, "azure_identities", "failure"), 1);
    }

    #[test]
    fn configure_auth_rejects_cross_protocol_identity_paths() {
        let runtime = dev_runtime("127.0.0.1:0".parse().unwrap());
        let azure_with_s3_path = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            ("TALON_GATEWAY_PROTOCOL", "azure"),
            (
                "TALON_GATEWAY_S3_CLIENT_IDENTITIES_PATH",
                "/identities.json",
            ),
        ])
        .unwrap();
        assert!(configure_auth(&runtime, &azure_with_s3_path).is_err());

        let s3_with_azure_path = settings(&[
            ("TALON_COORDINATOR_ADDR", "coordinator:7411"),
            (
                "TALON_GATEWAY_AZURE_CLIENT_IDENTITIES_PATH",
                "/identities.json",
            ),
        ])
        .unwrap();
        assert!(configure_auth(&runtime, &s3_with_azure_path).is_err());
    }

    #[tokio::test]
    async fn unchanged_files_still_count_reload_heartbeats() {
        let mut gateway = LiveGateway::start().await;
        gateway.poll();
        gateway.poll();
        let metrics = gateway.runtime.metrics();
        assert_eq!(reload_count(metrics, "s3_identities", "unchanged"), 2);
        assert_eq!(reload_count(metrics, "authorization", "unchanged"), 2);
        assert_eq!(reload_count(metrics, "s3_identities", "success"), 0);
        assert_eq!(reload_count(metrics, "s3_identities", "failure"), 0);
        gateway.stop().await;
    }

    #[tokio::test]
    async fn files_reload_independently_and_empty_grants_deny_all() {
        let mut gateway = LiveGateway::start().await;
        std::fs::write(gateway.identities_path(), identity_json("key-two")).unwrap();
        std::fs::write(gateway.authorization_path(), "{").unwrap();
        gateway.poll();
        assert_eq!(
            reload_count(gateway.runtime.metrics(), "s3_identities", "success"),
            1
        );
        assert_eq!(
            reload_count(gateway.runtime.metrics(), "authorization", "failure"),
            1
        );
        // The new identity is live while the last-good policy still grants read.
        assert_eq!(
            signed_status(gateway.address, "key-two", "secret-of-key-two").await,
            StatusCode::OK
        );

        // An empty grant list is a valid policy and denies every request.
        std::fs::write(gateway.authorization_path(), r#"{"grants": []}"#).unwrap();
        gateway.poll();
        assert_eq!(
            reload_count(gateway.runtime.metrics(), "authorization", "success"),
            1
        );
        assert_eq!(
            signed_status(gateway.address, "key-two", "secret-of-key-two").await,
            StatusCode::FORBIDDEN
        );
        gateway.stop().await;
    }
}
