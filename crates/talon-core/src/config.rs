//! Layered configuration resolution.
//!
//! Configuration is resolved from four layers, highest precedence first:
//!
//! 1. **CLI flags** — debugging / one-off overrides.
//! 2. **Environment** — deployment injection, secrets, node identity.
//! 3. **Config file** (TOML) — stable parameters (ports, block size, cache
//!    dirs, capacity, backend).
//! 4. **Defaults** — compiled-in fallbacks.
//!
//! Each concrete config type pairs a fully-resolved struct (e.g.
//! [`WorkerConfig`]) with a *patch* struct whose fields are all optional. A
//! patch is produced from each layer and folded onto the defaults in
//! precedence order via [`Patch::merge`]; the result is [`validate`]d.
//!
//! Configured secrets are wrapped to redact debug output and are never
//! serialized.
//!
//! [`validate`]: WorkerConfig::validate

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

use crate::namespace_rules;
use crate::status::MAX_STATUS_FIELD_BYTES;
use crate::{
    Backend, ControlTlsConfig, ControlTlsConfigPatch, Error, ObjectNamespace,
    ObjectNamespacePolicy, RateLimitPolicy, Result,
};

pub use crate::namespace_rules::NamespaceCacheConfig;

/// A configuration patch: a set of optionally-present overrides.
///
/// Higher-precedence patches are merged *onto* lower-precedence values so that
/// only explicitly-set fields override what came before.
pub trait Patch {
    /// Overlay `self` onto `base`, letting `self`'s set fields win.
    fn merge(self, base: Self) -> Self;
}

/// A configuration secret whose debug output never exposes its contents.
#[derive(Clone, PartialEq, Deserialize)]
#[serde(transparent)]
pub struct Sensitive<T>(T);

impl<T> Sensitive<T> {
    /// Access the value explicitly when constructing credentials.
    pub fn expose(&self) -> &T {
        &self.0
    }
}

impl<T> From<T> for Sensitive<T> {
    fn from(value: T) -> Self {
        Self(value)
    }
}

impl<T> std::fmt::Debug for Sensitive<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[REDACTED]")
    }
}

fn merge_control_tls(
    higher: Option<ControlTlsConfigPatch>,
    lower: Option<ControlTlsConfigPatch>,
) -> Option<ControlTlsConfigPatch> {
    match (higher, lower) {
        (Some(higher), Some(lower)) => Some(higher.merge(lower)),
        (Some(patch), None) | (None, Some(patch)) => Some(patch),
        (None, None) => None,
    }
}

fn optional_control_tls_patch(
    ca_cert_path: Option<String>,
    cert_path: Option<String>,
    key_path: Option<String>,
    trust_domain: Option<String>,
) -> Option<ControlTlsConfigPatch> {
    let patch = ControlTlsConfigPatch {
        ca_cert_path: ca_cert_path.map(PathBuf::from),
        cert_path: cert_path.map(PathBuf::from),
        key_path: key_path.map(PathBuf::from),
        trust_domain,
    };
    (!patch.is_empty()).then_some(patch)
}

/// Parse the boolean dialect every Talon surface accepts: `true|1|yes` /
/// `false|0|no`, case-insensitive.
///
/// Returns `None` when the value is not a boolean; callers attach the
/// variable name and their own error type, and decide what absence means.
/// Shared so the worker, gateway, and FUSE binaries cannot drift into
/// different dialects for the same `TALON_*` variable.
pub fn parse_bool_value(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Some(true),
        "false" | "0" | "no" => Some(false),
        _ => None,
    }
}

/// One configurable setting, described once and reused by both the runtime
/// environment parser and the generated documentation.
///
/// This is the single source of truth for a process's `TALON_*` environment
/// variables: [`from_env`](WorkerConfigPatch::from_env) reads the names from
/// here, and the documentation generator renders the same list, so the config
/// reference cannot drift from the code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfigVar {
    /// Environment variable name, e.g. `TALON_WORKER_LISTEN`.
    pub env: &'static str,
    /// Equivalent config-file key / CLI flag stem, or `"(env only)"`.
    pub key: &'static str,
    /// Default value shown in docs, or `None` when there is no documented default.
    pub default: Option<&'static str>,
    /// Whether this setting is also settable as a CLI flag (`--<key>`).
    pub cli: bool,
    /// Whether the input should be handled as sensitive.
    pub secret: bool,
    /// One-line description.
    pub help: &'static str,
}

/// An explicit bucket/container origin; credentials never inherit from worker defaults.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BucketConfig {
    pub name: String,
    #[serde(default)]
    pub credentials_source: String,
    pub s3_region: Option<String>,
    pub s3_endpoint: Option<String>,
    pub s3_path_style: Option<bool>,
    #[serde(skip_serializing)]
    pub s3_access_key_id: Option<String>,
    #[serde(skip_serializing)]
    pub s3_secret_access_key: Option<Sensitive<String>>,
    #[serde(skip_serializing)]
    pub s3_session_token: Option<Sensitive<String>>,
    pub gcs_endpoint: Option<String>,
    #[serde(skip_serializing)]
    pub gcs_access_key_id: Option<String>,
    #[serde(skip_serializing)]
    pub gcs_secret_access_key: Option<Sensitive<String>>,
    pub azure_account: Option<String>,
    pub azure_endpoint: Option<String>,
    #[serde(skip_serializing)]
    pub azure_shared_key: Option<Sensitive<String>>,
    #[serde(skip_serializing)]
    pub credential_broker_url: Option<Sensitive<String>>,
    #[serde(skip_serializing)]
    pub credential_broker_request: Option<Sensitive<serde_json::Value>>,
    /// Per-attempt Broker timeout in milliseconds; omitted uses the default of 3000.
    pub credential_broker_timeout_ms: Option<u64>,
}

impl BucketConfig {
    /// Check a resolved record before constructing its backend or fetching credentials.
    pub fn validate(&self, backend: Backend) -> Result<()> {
        self.validate_config(backend, Some(&self.credentials_source))
    }

    /// Validate bucket addressing and timeout for the worker's Pod IAM route.
    pub fn validate_addressing(&self, backend: Backend) -> Result<()> {
        self.validate_config(backend, None)
    }

    fn validate_config(&self, backend: Backend, credentials_source: Option<&str>) -> Result<()> {
        if self.credential_broker_timeout_ms == Some(0) {
            return Err(Error::Other(
                "credential_broker_timeout_ms must be positive".into(),
            ));
        }
        if self.name.is_empty()
            || matches!(self.name.as_str(), "." | "..")
            || !self
                .name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        {
            return Err(Error::Other(
                "bucket name must be a nonempty, safe bucket/container component".into(),
            ));
        }
        if credentials_source.is_some_and(|source| !matches!(source, "aksk" | "iam" | "broker")) {
            return Err(Error::Other(
                "bucket credentials_source must be aksk, iam, or broker".into(),
            ));
        }
        let require = |value: Option<&str>, field: &str| {
            if value.is_some_and(|value| !value.trim().is_empty()) {
                Ok(())
            } else {
                Err(Error::Other(format!("bucket requires nonempty {field}")))
            }
        };
        match backend {
            Backend::S3 | Backend::Ali | Backend::Tc => {
                require(self.s3_region.as_deref(), "s3_region")?;
                if backend.requires_s3_endpoint() {
                    require(self.s3_endpoint.as_deref(), "s3_endpoint")?;
                }
            }
            Backend::Azure => require(self.azure_account.as_deref(), "azure_account")?,
            Backend::Gcs => {}
        }
        match credentials_source {
            Some("aksk") => match backend {
                Backend::S3 | Backend::Ali | Backend::Tc => {
                    require(self.s3_access_key_id.as_deref(), "s3_access_key_id")?;
                    require(
                        self.s3_secret_access_key
                            .as_ref()
                            .map(|value| value.expose().as_str()),
                        "s3_secret_access_key",
                    )?;
                }
                Backend::Gcs => {
                    require(self.gcs_access_key_id.as_deref(), "gcs_access_key_id")?;
                    require(
                        self.gcs_secret_access_key
                            .as_ref()
                            .map(|value| value.expose().as_str()),
                        "gcs_secret_access_key",
                    )?;
                }
                Backend::Azure => require(
                    self.azure_shared_key
                        .as_ref()
                        .map(|value| value.expose().as_str()),
                    "azure_shared_key",
                )?,
            },
            Some("broker") => {
                require(
                    self.credential_broker_url
                        .as_ref()
                        .map(|value| value.expose().as_str()),
                    "credential_broker_url",
                )?;
                if self.credential_broker_request.is_none() {
                    return Err(Error::Other(
                        "bucket requires credential_broker_request".into(),
                    ));
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Worker-wide Broker settings from the `[broker]` table.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerConfig {
    /// Default Broker URL for requests without their own URL.
    pub broker_endpoint: Option<Sensitive<String>>,
    /// Per-attempt credential exchange timeout in milliseconds.
    pub timeout_ms: Option<u64>,
    pub s3_region: Option<String>,
    pub s3_endpoint: Option<String>,
    pub s3_path_style: Option<bool>,
    pub gcs_endpoint: Option<String>,
    pub azure_account: Option<String>,
    pub azure_endpoint: Option<String>,
}

/// Fully-resolved worker configuration.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WorkerConfig {
    /// Address the worker's RPC service binds to.
    pub listen: String,
    /// Routable address advertised to the coordinator for clients to dial.
    ///
    /// Distinct from [`listen`](Self::listen) so a worker can bind a wildcard
    /// address (e.g. `0.0.0.0:7001`) for reachability while advertising a
    /// concrete routable address. Defaults to `listen` when unset.
    pub advertise_addr: String,
    /// Address the worker's HTTP administration service binds to.
    pub admin_listen: String,
    /// Address of the coordinator to register with.
    pub coordinator: String,
    /// Dedicated mTLS listener for coordinator-initiated privileged traffic.
    pub control_listen: Option<String>,
    /// Logical cluster advertised in node status.
    pub cluster_id: String,
    /// Optional mTLS material for the privileged coordinator-worker channel.
    pub control_tls: Option<ControlTlsConfig>,
    /// Operator-owned grants loaded from mounted static policy data.
    #[serde(skip_serializing)]
    pub namespace_policy: Option<ObjectNamespacePolicy>,
    pub namespace_policy_path: Option<PathBuf>,
    /// Stable node identity; defaults to the RPC listen address when unset.
    pub node_id: Option<String>,
    /// Control-plane heartbeat interval in milliseconds. After a detected failure,
    /// readiness expires within three intervals of the last accepted heartbeat
    /// (capped at 15 seconds).
    pub heartbeat_interval_ms: u64,
    /// Logical block size in bytes (256 MiB default).
    pub block_size: u32,
    /// One or more cache directory roots on local NVMe.
    pub cache_dirs: Vec<PathBuf>,
    /// Clear incompatible cache state while preserving the Worker identity. Defaults to true.
    pub reset_incompatible_cache: bool,
    /// Total cache capacity in bytes across all cache dirs.
    pub capacity_bytes: u64,
    /// Target packed segment size, including its index.
    pub small_object_segment_bytes: u64,
    /// Upper exclusive object size for packed storage; defaults to 1 MiB.
    /// Zero disables the engine. Changing this value makes existing routing
    /// incompatible; `reset_incompatible_cache` controls whether startup clears it.
    pub small_object_threshold_bytes: u64,
    /// Worker-wide whole-block cached descriptor limit, shared by namespaces.
    /// Zero disables caching. Startup-only; active readers and sockets hold extra FDs.
    pub whole_fd_cache_capacity: usize,
    /// Worker-wide paged cached descriptor limit, shared by namespaces.
    /// Zero disables caching. Startup-only; active readers and sockets hold extra FDs.
    pub page_fd_cache_capacity: usize,
    /// Maximum concurrently running background maintenance tasks.
    pub background_task_concurrency: usize,
    /// Shared local disk I/O concurrency for background maintenance.
    pub background_io_concurrency: usize,
    /// Maximum entries scanned per watermark eviction or stale GC batch.
    pub background_scan_batch_size: usize,
    /// Maximum deletion candidates per watermark eviction or stale GC batch.
    pub background_delete_batch_size: usize,
    /// Shared background disk read/write MB/s (decimal); zero disables throttling.
    pub background_io_max_mb_per_sec: u64,
    /// Shared background deletion work items per second; zero disables throttling.
    pub background_delete_max_per_sec: u64,
    /// Enable background eviction at cache occupancy watermarks.
    pub async_eviction_enabled: bool,
    /// Reclaim idle cache entries whose backend object no longer exists.
    pub stale_gc_enabled: bool,
    /// Maximum concurrent backend HEAD checks in stale GC.
    pub stale_gc_head_concurrency: usize,
    /// Backend HEAD requests per second for stale GC; zero disables throttling.
    pub stale_gc_head_max_per_sec: u64,
    /// Start background eviction at this fraction of capacity_bytes.
    pub async_eviction_high_watermark: f64,
    /// Stop background eviction at or below this fraction of capacity_bytes.
    pub async_eviction_low_watermark: f64,
    /// Background cache occupancy check interval in minutes.
    pub async_eviction_check_interval_minutes: u64,
    /// L1 DRAM cache capacity in bytes. Zero disables L1.
    pub l1_capacity_bytes: u64,
    /// Fixed L1 DRAM page size in bytes.
    pub l1_page_size_bytes: u64,
    /// L2 page size in bytes. Zero (default) keeps whole-block L2: a miss
    /// materializes the entire block as one file. Non-zero enables *paged* L2,
    /// where a miss fetches and stores only the pages a read touches — far less
    /// backend traffic and disk for point-query workloads.
    pub l2_page_size_bytes: u64,
    /// Maximum independent paged-miss runs one read may fetch and commit at
    /// once. This bounds a fragmented block's fan-out to the backend and local
    /// cache while still overlapping unrelated misses.
    pub paged_miss_run_concurrency: usize,
    /// Reclaim misplaced cache blocks on membership changes and hourly admission checks.
    pub ownership_gc_enabled: bool,
    /// Number of placement candidates to retain; must cover every reader replica count.
    pub ownership_gc_replicas: usize,
    /// Worker-wide LOAD payload bytes reserved through cache commit (default 1 GiB).
    pub load_inflight_bytes: u64,
    /// Page time to idle in hours; 0 disables idle expiration.
    pub page_tti_hours: u64,
    /// Dirty page access checkpoint interval in minutes.
    pub page_access_checkpoint_interval_minutes: u64,
    /// Delay between complete page GC passes in minutes.
    pub page_gc_interval_minutes: u64,
    /// Delay between complete file cleanup passes in hours, independent of page GC.
    pub file_cleanup_interval_hours: u64,
    /// Maximum entries per watermark eviction or stale GC batch; does not limit page GC or file cleanup.
    pub page_gc_scan_batch_size: usize,
    /// Maximum deletion candidates per watermark eviction or stale GC batch; does not limit page GC or file cleanup.
    pub page_gc_delete_batch_size: usize,
    /// Maximum concurrent page GC deletion tasks.
    pub page_gc_io_concurrency: usize,
    /// Object-store backend and cloud selector for Broker IAM. Defaults to `azure`.
    pub backend: Option<String>,
    /// Explicit origins for the selected backend; absence preserves legacy routing.
    pub buckets: Option<Vec<BucketConfig>>,
    /// Azure Blob storage account for the backend origin (`None` if unset).
    ///
    /// The container is taken per-object from the request path; the SAS token is
    /// **not** stored here — it is read from the environment at use time (see
    /// [`azure_sas_from_env`]) so a secret never lands in a config struct or log.
    pub azure_account: Option<String>,
    /// Optional Azure endpoint host (`host` or `host:port`) overriding the public
    /// cloud `{account}.blob.core.windows.net`. Set to target an emulator
    /// (Azurite) or a latency proxy; enables path-style addressing. A value with
    /// an `http://` scheme selects plaintext; `https://` or a bare host keeps TLS.
    pub azure_endpoint: Option<String>,
    /// Optional synthetic backend latency knobs for the test/latency lab. All
    /// default to `None` (no injected latency); set any to wrap the backend HTTP
    /// client in a delay decorator.
    pub backend_delay_ms: Option<u64>,
    /// Upper bound of uniform per-request jitter (ms) added on top of the base
    /// delay. Requires the delay decorator (any latency knob set).
    pub backend_jitter_ms: Option<u64>,
    /// Optional bandwidth ceiling (bytes/second) modeled by the delay decorator.
    pub backend_throughput_bytes: Option<u64>,
    /// Retries after the initial attempt for a transient backend failure
    /// (`408/429/5xx` or a transport error). `Some(0)` disables retrying;
    /// per-attempt timeouts still apply. `None` uses the built-in default.
    pub backend_max_retries: Option<u32>,
    /// Base of the exponential backoff between retries, in milliseconds. The
    /// actual wait is drawn uniformly from `[0, base * 2^attempt]` (full jitter)
    /// so a fleet does not retry in lockstep.
    pub backend_retry_base_ms: Option<u64>,
    /// Ceiling on any single backoff wait, in milliseconds. Also clamps a
    /// `Retry-After` hint from the origin.
    pub backend_retry_max_delay_ms: Option<u64>,
    /// Fixed part of the per-attempt deadline, in milliseconds, covering connect
    /// and time-to-first-byte.
    pub backend_timeout_floor_ms: Option<u64>,
    /// Throughput floor (bytes/second) used to extend the per-attempt deadline
    /// by transfer size, so a 256 MiB block fetch is not held to the same
    /// deadline as a HEAD. `Some(0)` makes the deadline a flat
    /// `backend_timeout_floor_ms`.
    pub backend_min_throughput_bytes: Option<u64>,
    /// Region for S3 and S3-compatible backends (e.g. `us-east-1`).
    pub s3_region: Option<String>,
    /// S3 endpoint host override (e.g. a MinIO/LocalStack host). Defaults to the
    /// AWS regional endpoint. A value with an `http://` scheme selects plaintext.
    pub s3_endpoint: Option<String>,
    /// S3 access key id.
    #[serde(skip_serializing)]
    pub s3_access_key_id: Option<String>,
    /// Origin credential source: `aksk`, `iam`, or `broker`.
    pub credentials_source: Option<String>,
    /// S3 secret access key.
    #[serde(skip_serializing)]
    pub s3_secret_access_key: Option<Sensitive<String>>,
    /// Optional session token for temporary S3 credentials.
    #[serde(skip_serializing)]
    pub s3_session_token: Option<Sensitive<String>>,
    /// GCS HMAC access key id.
    #[serde(skip_serializing)]
    pub gcs_access_key_id: Option<String>,
    /// GCS HMAC secret access key.
    #[serde(skip_serializing)]
    pub gcs_secret_access_key: Option<Sensitive<String>>,
    /// Azure Storage Shared Key.
    #[serde(skip_serializing)]
    pub azure_shared_key: Option<Sensitive<String>>,
    /// Worker Broker URL for Pod IAM when a request supplies no Broker descriptor.
    #[serde(skip_serializing)]
    pub credential_endpoint: Option<Sensitive<String>>,
    /// Source storage overrides for the default Broker IAM route.
    #[serde(skip_serializing)]
    pub broker_origin: BucketConfig,
    /// Credential broker URL, which may contain authentication parameters.
    #[serde(skip_serializing)]
    pub credential_broker_url: Option<Sensitive<String>>,
    /// Credential broker JSON request body, parsed from a TOML table or JSON env value.
    #[serde(skip_serializing)]
    pub credential_broker_request: Option<Sensitive<serde_json::Value>>,
    /// Per-attempt Broker timeout in milliseconds; omitted uses the default of 3000.
    pub credential_broker_timeout_ms: Option<u64>,
    /// Use S3 path-style addressing (`endpoint/bucket/key`). Required by most
    /// S3-compatible emulators (LocalStack, MinIO).
    pub s3_path_style: Option<bool>,
    /// GCS endpoint host override (e.g. a fake-gcs-server host). Defaults to
    /// `storage.googleapis.com`. A value with an `http://` scheme is plaintext.
    pub gcs_endpoint: Option<String>,
    /// Number of io_uring rings serving the data plane.
    ///
    /// Runs the thread-per-core data plane: `n` threads, each with its own
    /// `monoio` ring pinned to a core, all binding the listen address with
    /// `SO_REUSEPORT` so the kernel distributes accepts.
    ///
    /// - `0` (the default) means **one ring per available core**.
    /// - `n > 0` runs exactly `n` rings.
    ///
    /// With `TALON_WORKER_ORIGIN_IO=tokio`, the worker falls back to the
    /// portable Tokio data plane when io_uring is unavailable (older kernels,
    /// restrictive seccomp, some container runtimes). The default native
    /// origin path requires io_uring. Also set
    /// `TALON_WORKER_FORCE_TOKIO_DATA_PLANE=1` to pin the legacy data plane.
    pub data_plane_rings: usize,
    /// Contribution of each data-plane thread to the worker-global connection
    /// budget. Defaults to 8192. Multiplied by the resolved Monoio ring count,
    /// or by the Tokio runtime worker-thread count on the fallback path.
    /// Idle accepted connections also consume this budget.
    pub data_plane_connections_per_thread: usize,
    /// Static per-namespace rate-limit policy. Disabled unless a `[rate_limits]`
    /// table sets `enabled = true`. This is the local, single-worker stage of
    /// the eventual-global-namespace-rate-limits design.
    pub rate_limits: RateLimitPolicy,
    /// Optional named cache policies; unknown namespaces inherit worker defaults.
    pub namespaces: std::collections::BTreeMap<String, NamespaceCacheConfig>,
    pub namespace_rules: Vec<crate::namespace_rules::NamespaceRule>,
}

/// Effective cache settings for one namespace.
#[derive(Debug, Clone, Copy)]
pub struct ResolvedNamespaceCacheConfig {
    pub l2_page_size_bytes: u64,
    pub l1_page_size_bytes: u64,
    pub page_tti_hours: u64,
    pub page_access_checkpoint_interval_minutes: u64,
    pub page_gc_interval_minutes: u64,
    pub paged_miss_run_concurrency: usize,
}

/// Convert a configured decimal MB/s rate to bytes per second.
pub const fn background_io_bytes_per_sec(mb_per_sec: u64) -> Option<u64> {
    mb_per_sec.checked_mul(1_000_000)
}

impl WorkerConfig {
    /// Parse the Worker backend, including the cloud names accepted as configuration aliases.
    pub fn resolved_backend(&self) -> Result<Backend> {
        match self.backend.as_deref().unwrap_or(worker_defaults::BACKEND) {
            "aws" | "s3" => Ok(Backend::S3),
            "gcs" | "gcp" => Ok(Backend::Gcs),
            "az" | "azure" | "blob" => Ok(Backend::Azure),
            "oss" | "ali" => Ok(Backend::Ali),
            "cos" | "tc" => Ok(Backend::Tc),
            value => Err(Error::Other(format!("unknown backend: {value}"))),
        }
    }

    /// Whether any legacy top-level credential field is explicitly configured.
    pub fn has_legacy_credentials(&self) -> bool {
        self.credentials_source.is_some()
            || self.s3_access_key_id.is_some()
            || self.s3_secret_access_key.is_some()
            || self.s3_session_token.is_some()
            || self.gcs_access_key_id.is_some()
            || self.gcs_secret_access_key.is_some()
            || self.azure_shared_key.is_some()
            || self.credential_broker_url.is_some()
            || self.credential_broker_request.is_some()
            || self.credential_broker_timeout_ms.is_some()
    }

    /// Resolve connection defaults and validate explicit origins without sharing credentials.
    pub fn resolved_buckets(&self) -> Result<Option<Vec<BucketConfig>>> {
        let Some(buckets) = self.buckets.as_ref().filter(|buckets| !buckets.is_empty()) else {
            return Ok(None);
        };
        if self.has_legacy_credentials() {
            return Err(Error::Other(
                "buckets cannot be combined with top-level credential fields".into(),
            ));
        }
        let backend = self.resolved_backend()?;
        let mut names = std::collections::HashSet::new();
        let mut resolved = buckets.clone();
        for bucket in &mut resolved {
            // Only connection settings inherit. An explicit record always owns
            // its credential source, direct keys, and broker configuration.
            match backend {
                Backend::S3 | Backend::Ali | Backend::Tc => {
                    bucket.s3_region = bucket.s3_region.take().or_else(|| self.s3_region.clone());
                    bucket.s3_endpoint = bucket
                        .s3_endpoint
                        .take()
                        .or_else(|| self.s3_endpoint.clone());
                    bucket.s3_path_style = bucket.s3_path_style.or(self.s3_path_style);
                }
                Backend::Gcs => {
                    bucket.gcs_endpoint = bucket
                        .gcs_endpoint
                        .take()
                        .or_else(|| self.gcs_endpoint.clone());
                }
                Backend::Azure => {
                    bucket.azure_account = bucket
                        .azure_account
                        .take()
                        .or_else(|| self.azure_account.clone());
                    bucket.azure_endpoint = bucket
                        .azure_endpoint
                        .take()
                        .or_else(|| self.azure_endpoint.clone());
                }
            }
            bucket.validate(backend)?;
            // Azure routing also keys only by container, even across accounts.
            if !names.insert(bucket.name.clone()) {
                return Err(Error::Other("duplicate bucket/container name".into()));
            }
        }
        Ok(Some(resolved))
    }

    /// Resolve default and per-bucket source addresses for Broker Pod IAM.
    pub fn resolved_broker(&self) -> Result<(BucketConfig, Vec<BucketConfig>)> {
        let origin = &self.broker_origin;
        let defaults = BucketConfig {
            s3_region: origin.s3_region.clone().or_else(|| self.s3_region.clone()),
            s3_endpoint: origin
                .s3_endpoint
                .clone()
                .or_else(|| self.s3_endpoint.clone()),
            s3_path_style: origin.s3_path_style.or(self.s3_path_style),
            gcs_endpoint: origin
                .gcs_endpoint
                .clone()
                .or_else(|| self.gcs_endpoint.clone()),
            azure_account: origin
                .azure_account
                .clone()
                .or_else(|| self.azure_account.clone()),
            azure_endpoint: origin
                .azure_endpoint
                .clone()
                .or_else(|| self.azure_endpoint.clone()),
            credential_broker_timeout_ms: self.credential_broker_timeout_ms,
            ..BucketConfig::default()
        };
        let mut buckets = self.buckets.clone().unwrap_or_default();
        if buckets.is_empty() {
            return Ok((defaults, buckets));
        }
        let backend = self.resolved_backend()?;
        let mut names = std::collections::HashSet::new();
        for bucket in &mut buckets {
            match backend {
                Backend::S3 | Backend::Ali | Backend::Tc => {
                    bucket.s3_region = bucket
                        .s3_region
                        .take()
                        .or_else(|| defaults.s3_region.clone());
                    bucket.s3_endpoint = bucket
                        .s3_endpoint
                        .take()
                        .or_else(|| defaults.s3_endpoint.clone());
                    bucket.s3_path_style = bucket.s3_path_style.or(defaults.s3_path_style);
                }
                Backend::Gcs => {
                    bucket.gcs_endpoint = bucket
                        .gcs_endpoint
                        .take()
                        .or_else(|| defaults.gcs_endpoint.clone());
                }
                Backend::Azure => {
                    bucket.azure_account = bucket
                        .azure_account
                        .take()
                        .or_else(|| defaults.azure_account.clone());
                    bucket.azure_endpoint = bucket
                        .azure_endpoint
                        .take()
                        .or_else(|| defaults.azure_endpoint.clone());
                }
            }
            bucket.validate_addressing(backend)?;
            if !names.insert(bucket.name.clone()) {
                return Err(Error::Other("duplicate bucket/container name".into()));
            }
        }
        Ok((defaults, buckets))
    }

    /// Return a complete, validated worker configuration for one namespace.
    pub fn for_namespace(&self, namespace: &crate::NamespaceId) -> Result<Self> {
        let cache = self.namespace_cache_config(namespace)?;
        let mut result = self.clone();
        result.namespaces.clear();
        result.namespace_rules.clear();
        result.l2_page_size_bytes = cache.l2_page_size_bytes;
        result.l1_page_size_bytes = cache.l1_page_size_bytes;
        result.page_tti_hours = cache.page_tti_hours;
        result.page_access_checkpoint_interval_minutes =
            cache.page_access_checkpoint_interval_minutes;
        result.page_gc_interval_minutes = cache.page_gc_interval_minutes;
        result.paged_miss_run_concurrency = cache.paged_miss_run_concurrency;
        result.validate()?;
        Ok(result)
    }

    /// Project cache settings from an already validated worker configuration.
    pub fn namespace_cache_config(
        &self,
        namespace: &crate::NamespaceId,
    ) -> Result<ResolvedNamespaceCacheConfig> {
        namespace
            .validate()
            .map_err(|e| Error::Other(e.to_string()))?;
        let name = namespace.effective_name();
        let defaults = NamespaceCacheConfig::default();
        let own = self.namespaces.get(name).unwrap_or(&defaults);
        Ok(ResolvedNamespaceCacheConfig {
            l2_page_size_bytes: own.l2_page_size_bytes.unwrap_or(self.l2_page_size_bytes),
            l1_page_size_bytes: own.l1_page_size_bytes.unwrap_or(self.l1_page_size_bytes),
            page_tti_hours: self.namespace_tti_hours(name),
            page_access_checkpoint_interval_minutes: own
                .page_access_checkpoint_interval_minutes
                .unwrap_or(self.page_access_checkpoint_interval_minutes),
            page_gc_interval_minutes: own
                .page_gc_interval_minutes
                .unwrap_or(self.page_gc_interval_minutes),
            paged_miss_run_concurrency: own
                .paged_miss_run_concurrency
                .unwrap_or(self.paged_miss_run_concurrency),
        })
    }

    pub fn namespace_overrides(&self, name: &str) -> NamespaceCacheConfig {
        namespace_rules::resolve(&self.namespace_rules, self.namespaces.get(name), name)
    }

    pub fn namespace_tti_hours(&self, name: &str) -> u64 {
        self.namespaces
            .get(name)
            .and_then(|own| own.page_tti_hours)
            .or_else(|| {
                namespace_rules::resolve_field(&self.namespace_rules, name, |rule| {
                    rule.page_tti_hours
                })
            })
            .unwrap_or(self.page_tti_hours)
    }

    /// Both deployment keys cap the same maintenance batch.
    pub fn maintenance_batch_limits(&self) -> (usize, usize) {
        (
            self.background_scan_batch_size
                .min(self.page_gc_scan_batch_size),
            self.background_delete_batch_size
                .min(self.page_gc_delete_batch_size),
        )
    }

    pub fn validate_namespace_tti(
        &self,
        overrides: &NamespaceCacheConfig,
        hours: u64,
    ) -> Result<()> {
        let paged = overrides
            .l2_page_size_bytes
            .unwrap_or(self.l2_page_size_bytes);
        let checkpoint = checked_duration_ms(
            "page_access_checkpoint_interval_minutes",
            overrides
                .page_access_checkpoint_interval_minutes
                .unwrap_or(self.page_access_checkpoint_interval_minutes),
            60_000,
        )?;
        validate_page_tti(
            checked_tti_ms(hours)?,
            paged != 0 || self.small_object_threshold_bytes != 0,
            checkpoint,
        )
    }
}

/// Read the Azure SAS token from the environment (`TALON_WORKER_AZURE_SAS`).
///
/// Returned as an opaque string and intended for immediate use; it is
/// deliberately kept out of [`WorkerConfig`] so it is never serialized, printed
/// via `Debug`, or logged.
pub fn azure_sas_from_env() -> Option<String> {
    std::env::var(worker_env::AZURE_SAS)
        .ok()
        .filter(|s| !s.is_empty())
}

/// Read the S3 secret access key from `TALON_WORKER_S3_SECRET_ACCESS_KEY`.
pub fn s3_secret_key_from_env() -> Option<String> {
    std::env::var(worker_env::S3_SECRET_ACCESS_KEY)
        .ok()
        .filter(|s| !s.is_empty())
}

/// Read the S3 STS session token from `TALON_WORKER_S3_SESSION_TOKEN`.
pub fn s3_session_token_from_env() -> Option<String> {
    std::env::var(worker_env::S3_SESSION_TOKEN)
        .ok()
        .filter(|s| !s.is_empty())
}

/// Read the GCS OAuth2 bearer token from the environment
/// (`TALON_WORKER_GCS_BEARER_TOKEN`). Env-only; never serialized or logged.
pub fn gcs_bearer_from_env() -> Option<String> {
    std::env::var(worker_env::GCS_BEARER_TOKEN)
        .ok()
        .filter(|s| !s.is_empty())
}

// Keep typed defaults and their public schema text in sync.
macro_rules! scalar_defaults {
    ($($name:ident: $ty:ty = $value:literal),* $(,)?) => {
        $(pub const $name: $ty = $value;)*
        pub(super) mod text {
            $(pub const $name: &str = stringify!($value);)*
        }
    };
}

mod worker_defaults {
    pub const LISTEN: &str = "127.0.0.1:7001";
    pub const ADMIN_LISTEN: &str = "127.0.0.1:8001";
    pub const COORDINATOR: &str = "127.0.0.1:7000";
    pub const CLUSTER_ID: &str = "default";
    pub const CACHE_DIRS: &str = "/var/cache/talon";
    pub const BACKEND: &str = "azure";

    scalar_defaults! {
        HEARTBEAT_INTERVAL_MS: u64 = 5000,
        BLOCK_SIZE: u32 = 268435456,
        RESET_INCOMPATIBLE_CACHE: bool = true,
        CAPACITY_BYTES: u64 = 68719476736,
        SMALL_OBJECT_SEGMENT_BYTES: u64 = 67108864,
        SMALL_OBJECT_THRESHOLD_BYTES: u64 = 1048576,
        WHOLE_FD_CACHE_CAPACITY: usize = 1024,
        PAGE_FD_CACHE_CAPACITY: usize = 16384,
        BACKGROUND_TASK_CONCURRENCY: usize = 2,
        BACKGROUND_IO_CONCURRENCY: usize = 4,
        BACKGROUND_SCAN_BATCH_SIZE: usize = 65536,
        BACKGROUND_DELETE_BATCH_SIZE: usize = 1024,
        BACKGROUND_IO_MAX_MB_PER_SEC: u64 = 8,
        BACKGROUND_DELETE_MAX_PER_SEC: u64 = 1024,
        ASYNC_EVICTION_ENABLED: bool = true,
        STALE_GC_ENABLED: bool = true,
        STALE_GC_HEAD_CONCURRENCY: usize = 4,
        STALE_GC_HEAD_MAX_PER_SEC: u64 = 32,
        ASYNC_EVICTION_HIGH_WATERMARK: f64 = 0.9,
        ASYNC_EVICTION_LOW_WATERMARK: f64 = 0.8,
        ASYNC_EVICTION_CHECK_INTERVAL_MINUTES: u64 = 1,
        L1_CAPACITY_BYTES: u64 = 0,
        L1_PAGE_SIZE_BYTES: u64 = 262144,
        L2_PAGE_SIZE_BYTES: u64 = 0,
        PAGED_MISS_RUN_CONCURRENCY: usize = 8,
        OWNERSHIP_GC_ENABLED: bool = true,
        OWNERSHIP_GC_REPLICAS: usize = 1,
        LOAD_INFLIGHT_BYTES: u64 = 1073741824,
        PAGE_TTI_HOURS: u64 = 0,
        PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES: u64 = 1,
        PAGE_GC_INTERVAL_MINUTES: u64 = 10,
        FILE_CLEANUP_INTERVAL_HOURS: u64 = 1,
        PAGE_GC_SCAN_BATCH_SIZE: usize = 65536,
        PAGE_GC_DELETE_BATCH_SIZE: usize = 1024,
        PAGE_GC_IO_CONCURRENCY: usize = 4,
        BACKEND_MAX_RETRIES: u32 = 3,
        BACKEND_RETRY_BASE_MS: u64 = 100,
        BACKEND_RETRY_MAX_DELAY_MS: u64 = 5000,
        BACKEND_TIMEOUT_FLOOR_MS: u64 = 5000,
        BACKEND_MIN_THROUGHPUT_BYTES: u64 = 10485760,
        BROKER_REQUEST_TIMEOUT_MS: u64 = 3000,
        DATA_PLANE_RINGS: usize = 0,
        DATA_PLANE_CONNECTIONS_PER_THREAD: usize = 8192,
    }
}

pub(crate) use worker_defaults::BROKER_REQUEST_TIMEOUT_MS;
pub use worker_defaults::{
    BACKEND as DEFAULT_WORKER_BACKEND, BACKEND_MAX_RETRIES as DEFAULT_BACKEND_MAX_RETRIES,
    BACKEND_MIN_THROUGHPUT_BYTES as DEFAULT_BACKEND_MIN_THROUGHPUT_BYTES,
    BACKEND_RETRY_BASE_MS as DEFAULT_BACKEND_RETRY_BASE_MS,
    BACKEND_RETRY_MAX_DELAY_MS as DEFAULT_BACKEND_RETRY_MAX_DELAY_MS,
    BACKEND_TIMEOUT_FLOOR_MS as DEFAULT_BACKEND_TIMEOUT_FLOOR_MS,
};
pub const DEFAULT_PAGED_MISS_RUN_CONCURRENCY: usize = worker_defaults::PAGED_MISS_RUN_CONCURRENCY;
pub const DEFAULT_LOAD_INFLIGHT_BYTES: u64 = worker_defaults::LOAD_INFLIGHT_BYTES;

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            listen: worker_defaults::LISTEN.into(),
            advertise_addr: worker_defaults::LISTEN.into(),
            admin_listen: worker_defaults::ADMIN_LISTEN.into(),
            coordinator: worker_defaults::COORDINATOR.into(),
            control_listen: None,
            cluster_id: worker_defaults::CLUSTER_ID.into(),
            control_tls: None,
            namespace_policy: None,
            namespace_policy_path: None,
            node_id: None,
            heartbeat_interval_ms: worker_defaults::HEARTBEAT_INTERVAL_MS,
            block_size: worker_defaults::BLOCK_SIZE,
            cache_dirs: vec![PathBuf::from(worker_defaults::CACHE_DIRS)],
            reset_incompatible_cache: worker_defaults::RESET_INCOMPATIBLE_CACHE,
            capacity_bytes: worker_defaults::CAPACITY_BYTES,
            small_object_segment_bytes: worker_defaults::SMALL_OBJECT_SEGMENT_BYTES,
            small_object_threshold_bytes: worker_defaults::SMALL_OBJECT_THRESHOLD_BYTES,
            whole_fd_cache_capacity: worker_defaults::WHOLE_FD_CACHE_CAPACITY,
            page_fd_cache_capacity: worker_defaults::PAGE_FD_CACHE_CAPACITY,
            background_task_concurrency: worker_defaults::BACKGROUND_TASK_CONCURRENCY,
            background_io_concurrency: worker_defaults::BACKGROUND_IO_CONCURRENCY,
            background_scan_batch_size: worker_defaults::BACKGROUND_SCAN_BATCH_SIZE,
            background_delete_batch_size: worker_defaults::BACKGROUND_DELETE_BATCH_SIZE,
            background_io_max_mb_per_sec: worker_defaults::BACKGROUND_IO_MAX_MB_PER_SEC,
            background_delete_max_per_sec: worker_defaults::BACKGROUND_DELETE_MAX_PER_SEC,
            async_eviction_enabled: worker_defaults::ASYNC_EVICTION_ENABLED,
            stale_gc_enabled: worker_defaults::STALE_GC_ENABLED,
            stale_gc_head_concurrency: worker_defaults::STALE_GC_HEAD_CONCURRENCY,
            stale_gc_head_max_per_sec: worker_defaults::STALE_GC_HEAD_MAX_PER_SEC,
            async_eviction_high_watermark: worker_defaults::ASYNC_EVICTION_HIGH_WATERMARK,
            async_eviction_low_watermark: worker_defaults::ASYNC_EVICTION_LOW_WATERMARK,
            async_eviction_check_interval_minutes:
                worker_defaults::ASYNC_EVICTION_CHECK_INTERVAL_MINUTES,
            l1_capacity_bytes: worker_defaults::L1_CAPACITY_BYTES,
            l1_page_size_bytes: worker_defaults::L1_PAGE_SIZE_BYTES,
            l2_page_size_bytes: worker_defaults::L2_PAGE_SIZE_BYTES,
            paged_miss_run_concurrency: worker_defaults::PAGED_MISS_RUN_CONCURRENCY,
            ownership_gc_enabled: worker_defaults::OWNERSHIP_GC_ENABLED,
            ownership_gc_replicas: worker_defaults::OWNERSHIP_GC_REPLICAS,
            load_inflight_bytes: worker_defaults::LOAD_INFLIGHT_BYTES,
            page_tti_hours: worker_defaults::PAGE_TTI_HOURS,
            page_access_checkpoint_interval_minutes:
                worker_defaults::PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES,
            page_gc_interval_minutes: worker_defaults::PAGE_GC_INTERVAL_MINUTES,
            file_cleanup_interval_hours: worker_defaults::FILE_CLEANUP_INTERVAL_HOURS,
            page_gc_scan_batch_size: worker_defaults::PAGE_GC_SCAN_BATCH_SIZE,
            page_gc_delete_batch_size: worker_defaults::PAGE_GC_DELETE_BATCH_SIZE,
            page_gc_io_concurrency: worker_defaults::PAGE_GC_IO_CONCURRENCY,
            backend: None,
            buckets: None,
            azure_account: None,
            azure_endpoint: None,
            backend_delay_ms: None,
            backend_jitter_ms: None,
            backend_throughput_bytes: None,
            backend_max_retries: None,
            backend_retry_base_ms: None,
            backend_retry_max_delay_ms: None,
            backend_timeout_floor_ms: None,
            backend_min_throughput_bytes: None,
            s3_region: None,
            s3_endpoint: None,
            s3_access_key_id: None,
            credentials_source: None,
            s3_secret_access_key: None,
            s3_session_token: None,
            gcs_access_key_id: None,
            gcs_secret_access_key: None,
            azure_shared_key: None,
            credential_endpoint: None,
            broker_origin: BucketConfig::default(),
            credential_broker_url: None,
            credential_broker_request: None,
            credential_broker_timeout_ms: None,
            s3_path_style: None,
            gcs_endpoint: None,
            data_plane_rings: worker_defaults::DATA_PLANE_RINGS,
            data_plane_connections_per_thread: worker_defaults::DATA_PLANE_CONNECTIONS_PER_THREAD,
            rate_limits: RateLimitPolicy::default(),
            namespaces: Default::default(),
            namespace_rules: Default::default(),
        }
    }
}

/// An optional-field overlay for [`WorkerConfig`].
///
/// Deserialized from the config file, and also assembled from env and CLI
/// layers. Every field is optional so a layer only overrides what it sets.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfigPatch {
    /// Override for [`WorkerConfig::listen`].
    pub listen: Option<String>,
    /// Override for [`WorkerConfig::advertise_addr`].
    pub advertise_addr: Option<String>,
    /// Override for [`WorkerConfig::admin_listen`].
    pub admin_listen: Option<String>,
    /// Override for [`WorkerConfig::coordinator`].
    pub coordinator: Option<String>,
    /// Override for [`WorkerConfig::control_listen`].
    pub control_listen: Option<String>,
    /// Override for [`WorkerConfig::cluster_id`].
    pub cluster_id: Option<String>,
    /// Optional `[control_tls]` block.
    pub control_tls: Option<ControlTlsConfigPatch>,
    /// Path to a static object namespace authorization policy.
    pub namespace_policy_path: Option<PathBuf>,
    /// Override for [`WorkerConfig::node_id`].
    pub node_id: Option<String>,
    /// Override for [`WorkerConfig::heartbeat_interval_ms`].
    pub heartbeat_interval_ms: Option<u64>,
    /// Override for [`WorkerConfig::block_size`].
    pub block_size: Option<u32>,
    /// Override for [`WorkerConfig::cache_dirs`].
    pub cache_dirs: Option<Vec<PathBuf>>,
    /// Override for [`WorkerConfig::reset_incompatible_cache`].
    pub reset_incompatible_cache: Option<bool>,
    /// Override for [`WorkerConfig::capacity_bytes`].
    pub capacity_bytes: Option<u64>,
    pub small_object_segment_bytes: Option<u64>,
    pub small_object_threshold_bytes: Option<u64>,
    /// Override for [`WorkerConfig::whole_fd_cache_capacity`].
    pub whole_fd_cache_capacity: Option<usize>,
    /// Override for [`WorkerConfig::page_fd_cache_capacity`].
    pub page_fd_cache_capacity: Option<usize>,
    /// Override for [`WorkerConfig::background_task_concurrency`].
    pub background_task_concurrency: Option<usize>,
    /// Override for [`WorkerConfig::background_io_concurrency`].
    pub background_io_concurrency: Option<usize>,
    /// Override for [`WorkerConfig::background_scan_batch_size`].
    pub background_scan_batch_size: Option<usize>,
    /// Override for [`WorkerConfig::background_delete_batch_size`].
    pub background_delete_batch_size: Option<usize>,
    /// Override for [`WorkerConfig::background_io_max_mb_per_sec`].
    pub background_io_max_mb_per_sec: Option<u64>,
    /// Override for [`WorkerConfig::background_delete_max_per_sec`].
    pub background_delete_max_per_sec: Option<u64>,
    /// Override for [`WorkerConfig::async_eviction_enabled`].
    pub async_eviction_enabled: Option<bool>,
    /// Override for [`WorkerConfig::stale_gc_enabled`].
    pub stale_gc_enabled: Option<bool>,
    /// Override for [`WorkerConfig::stale_gc_head_concurrency`].
    pub stale_gc_head_concurrency: Option<usize>,
    /// Override for [`WorkerConfig::stale_gc_head_max_per_sec`].
    pub stale_gc_head_max_per_sec: Option<u64>,
    /// Override for [`WorkerConfig::async_eviction_high_watermark`].
    pub async_eviction_high_watermark: Option<f64>,
    /// Override for [`WorkerConfig::async_eviction_low_watermark`].
    pub async_eviction_low_watermark: Option<f64>,
    /// Override for [`WorkerConfig::async_eviction_check_interval_minutes`].
    pub async_eviction_check_interval_minutes: Option<u64>,
    /// Override for [`WorkerConfig::l1_capacity_bytes`].
    pub l1_capacity_bytes: Option<u64>,
    /// Override for [`WorkerConfig::l1_page_size_bytes`].
    pub l1_page_size_bytes: Option<u64>,
    /// Override for [`WorkerConfig::l2_page_size_bytes`].
    pub l2_page_size_bytes: Option<u64>,
    /// Override for [`WorkerConfig::paged_miss_run_concurrency`].
    pub paged_miss_run_concurrency: Option<usize>,
    /// Override for [`WorkerConfig::ownership_gc_enabled`].
    pub ownership_gc_enabled: Option<bool>,
    /// Override for [`WorkerConfig::ownership_gc_replicas`].
    pub ownership_gc_replicas: Option<usize>,
    /// Override for [`WorkerConfig::load_inflight_bytes`].
    pub load_inflight_bytes: Option<u64>,
    /// Override for [`WorkerConfig::page_tti_hours`].
    pub page_tti_hours: Option<u64>,
    /// Override for [`WorkerConfig::page_access_checkpoint_interval_minutes`].
    pub page_access_checkpoint_interval_minutes: Option<u64>,
    /// Override for [`WorkerConfig::page_gc_interval_minutes`].
    pub page_gc_interval_minutes: Option<u64>,
    /// Override for [`WorkerConfig::file_cleanup_interval_hours`].
    pub file_cleanup_interval_hours: Option<u64>,
    /// Override for [`WorkerConfig::page_gc_scan_batch_size`].
    pub page_gc_scan_batch_size: Option<usize>,
    /// Override for [`WorkerConfig::page_gc_delete_batch_size`].
    pub page_gc_delete_batch_size: Option<usize>,
    /// Override for [`WorkerConfig::page_gc_io_concurrency`].
    pub page_gc_io_concurrency: Option<usize>,
    /// Override for [`WorkerConfig::backend`].
    pub backend: Option<String>,
    /// Explicit origins, replaced as a whole by a higher-precedence layer.
    pub buckets: Option<Vec<BucketConfig>>,
    /// Override for [`WorkerConfig::azure_account`].
    pub azure_account: Option<String>,
    /// Override for [`WorkerConfig::azure_endpoint`].
    pub azure_endpoint: Option<String>,
    /// Override for [`WorkerConfig::backend_delay_ms`].
    pub backend_delay_ms: Option<u64>,
    /// Override for [`WorkerConfig::backend_jitter_ms`].
    pub backend_jitter_ms: Option<u64>,
    /// Override for [`WorkerConfig::backend_throughput_bytes`].
    pub backend_throughput_bytes: Option<u64>,
    /// Override for [`WorkerConfig::backend_max_retries`].
    pub backend_max_retries: Option<u32>,
    /// Override for [`WorkerConfig::backend_retry_base_ms`].
    pub backend_retry_base_ms: Option<u64>,
    /// Override for [`WorkerConfig::backend_retry_max_delay_ms`].
    pub backend_retry_max_delay_ms: Option<u64>,
    /// Override for [`WorkerConfig::backend_timeout_floor_ms`].
    pub backend_timeout_floor_ms: Option<u64>,
    /// Override for [`WorkerConfig::backend_min_throughput_bytes`].
    pub backend_min_throughput_bytes: Option<u64>,
    /// Override for [`WorkerConfig::s3_region`].
    pub s3_region: Option<String>,
    /// Override for [`WorkerConfig::s3_endpoint`].
    pub s3_endpoint: Option<String>,
    /// Override for [`WorkerConfig::s3_access_key_id`].
    pub s3_access_key_id: Option<String>,
    /// Override for [`WorkerConfig::credentials_source`].
    pub credentials_source: Option<String>,
    /// Override for [`WorkerConfig::s3_secret_access_key`].
    pub s3_secret_access_key: Option<Sensitive<String>>,
    /// Override for [`WorkerConfig::s3_session_token`].
    pub s3_session_token: Option<Sensitive<String>>,
    /// Override for [`WorkerConfig::gcs_access_key_id`].
    pub gcs_access_key_id: Option<String>,
    /// Override for [`WorkerConfig::gcs_secret_access_key`].
    pub gcs_secret_access_key: Option<Sensitive<String>>,
    /// Override for [`WorkerConfig::azure_shared_key`].
    pub azure_shared_key: Option<Sensitive<String>>,
    /// Optional `[broker]` table. Its fields take precedence over aliases in this layer.
    pub broker: Option<BrokerConfig>,
    /// Override for [`WorkerConfig::credential_endpoint`].
    pub credential_endpoint: Option<Sensitive<String>>,
    /// Override for [`WorkerConfig::credential_broker_url`].
    pub credential_broker_url: Option<Sensitive<String>>,
    /// Optional `[credential_broker_request]` table, replaced as a whole by higher layers.
    pub credential_broker_request: Option<Sensitive<serde_json::Value>>,
    /// Per-attempt Broker timeout in milliseconds; omitted uses the default of 3000.
    pub credential_broker_timeout_ms: Option<u64>,
    /// Override for [`WorkerConfig::s3_path_style`].
    pub s3_path_style: Option<bool>,
    /// Override for [`WorkerConfig::gcs_endpoint`].
    pub gcs_endpoint: Option<String>,
    /// Override for [`WorkerConfig::data_plane_rings`].
    pub data_plane_rings: Option<usize>,
    /// Override for [`WorkerConfig::data_plane_connections_per_thread`].
    pub data_plane_connections_per_thread: Option<usize>,
    /// Optional `[rate_limits]` table: the per-namespace rate-limit policy.
    pub rate_limits: Option<RateLimitPolicy>,
    pub namespaces: Option<std::collections::BTreeMap<String, NamespaceCacheConfig>>,
    pub namespace_rules: Option<Vec<crate::namespace_rules::NamespaceRule>>,
}

impl Patch for WorkerConfigPatch {
    fn merge(self, base: Self) -> Self {
        let broker = self.broker.unwrap_or_default();
        let base_broker = base.broker.unwrap_or_default();
        Self {
            listen: self.listen.or(base.listen),
            advertise_addr: self.advertise_addr.or(base.advertise_addr),
            admin_listen: self.admin_listen.or(base.admin_listen),
            coordinator: self.coordinator.or(base.coordinator),
            control_listen: self.control_listen.or(base.control_listen),
            cluster_id: self.cluster_id.or(base.cluster_id),
            control_tls: merge_control_tls(self.control_tls, base.control_tls),
            namespace_policy_path: self.namespace_policy_path.or(base.namespace_policy_path),
            node_id: self.node_id.or(base.node_id),
            heartbeat_interval_ms: self.heartbeat_interval_ms.or(base.heartbeat_interval_ms),
            block_size: self.block_size.or(base.block_size),
            cache_dirs: self.cache_dirs.or(base.cache_dirs),
            reset_incompatible_cache: self
                .reset_incompatible_cache
                .or(base.reset_incompatible_cache),
            capacity_bytes: self.capacity_bytes.or(base.capacity_bytes),
            small_object_segment_bytes: self
                .small_object_segment_bytes
                .or(base.small_object_segment_bytes),
            small_object_threshold_bytes: self
                .small_object_threshold_bytes
                .or(base.small_object_threshold_bytes),
            background_task_concurrency: self
                .background_task_concurrency
                .or(base.background_task_concurrency),
            background_io_concurrency: self
                .background_io_concurrency
                .or(base.background_io_concurrency),
            background_scan_batch_size: self
                .background_scan_batch_size
                .or(base.background_scan_batch_size),
            background_delete_batch_size: self
                .background_delete_batch_size
                .or(base.background_delete_batch_size),
            background_io_max_mb_per_sec: self
                .background_io_max_mb_per_sec
                .or(base.background_io_max_mb_per_sec),
            background_delete_max_per_sec: self
                .background_delete_max_per_sec
                .or(base.background_delete_max_per_sec),
            async_eviction_enabled: self.async_eviction_enabled.or(base.async_eviction_enabled),
            stale_gc_enabled: self.stale_gc_enabled.or(base.stale_gc_enabled),
            stale_gc_head_concurrency: self
                .stale_gc_head_concurrency
                .or(base.stale_gc_head_concurrency),
            stale_gc_head_max_per_sec: self
                .stale_gc_head_max_per_sec
                .or(base.stale_gc_head_max_per_sec),
            async_eviction_high_watermark: self
                .async_eviction_high_watermark
                .or(base.async_eviction_high_watermark),
            async_eviction_low_watermark: self
                .async_eviction_low_watermark
                .or(base.async_eviction_low_watermark),
            async_eviction_check_interval_minutes: self
                .async_eviction_check_interval_minutes
                .or(base.async_eviction_check_interval_minutes),
            whole_fd_cache_capacity: self
                .whole_fd_cache_capacity
                .or(base.whole_fd_cache_capacity),
            page_fd_cache_capacity: self.page_fd_cache_capacity.or(base.page_fd_cache_capacity),
            l1_capacity_bytes: self.l1_capacity_bytes.or(base.l1_capacity_bytes),
            l1_page_size_bytes: self.l1_page_size_bytes.or(base.l1_page_size_bytes),
            l2_page_size_bytes: self.l2_page_size_bytes.or(base.l2_page_size_bytes),
            paged_miss_run_concurrency: self
                .paged_miss_run_concurrency
                .or(base.paged_miss_run_concurrency),
            ownership_gc_enabled: self.ownership_gc_enabled.or(base.ownership_gc_enabled),
            ownership_gc_replicas: self.ownership_gc_replicas.or(base.ownership_gc_replicas),
            load_inflight_bytes: self.load_inflight_bytes.or(base.load_inflight_bytes),
            page_tti_hours: self.page_tti_hours.or(base.page_tti_hours),
            page_access_checkpoint_interval_minutes: self
                .page_access_checkpoint_interval_minutes
                .or(base.page_access_checkpoint_interval_minutes),
            page_gc_interval_minutes: self
                .page_gc_interval_minutes
                .or(base.page_gc_interval_minutes),
            file_cleanup_interval_hours: self
                .file_cleanup_interval_hours
                .or(base.file_cleanup_interval_hours),
            page_gc_scan_batch_size: self
                .page_gc_scan_batch_size
                .or(base.page_gc_scan_batch_size),
            page_gc_delete_batch_size: self
                .page_gc_delete_batch_size
                .or(base.page_gc_delete_batch_size),
            page_gc_io_concurrency: self.page_gc_io_concurrency.or(base.page_gc_io_concurrency),
            backend: self.backend.or(base.backend),
            buckets: self.buckets.or(base.buckets),
            azure_account: self.azure_account.or(base.azure_account),
            azure_endpoint: self.azure_endpoint.or(base.azure_endpoint),
            backend_delay_ms: self.backend_delay_ms.or(base.backend_delay_ms),
            backend_jitter_ms: self.backend_jitter_ms.or(base.backend_jitter_ms),
            backend_throughput_bytes: self
                .backend_throughput_bytes
                .or(base.backend_throughput_bytes),
            backend_max_retries: self.backend_max_retries.or(base.backend_max_retries),
            backend_retry_base_ms: self.backend_retry_base_ms.or(base.backend_retry_base_ms),
            backend_retry_max_delay_ms: self
                .backend_retry_max_delay_ms
                .or(base.backend_retry_max_delay_ms),
            backend_timeout_floor_ms: self
                .backend_timeout_floor_ms
                .or(base.backend_timeout_floor_ms),
            backend_min_throughput_bytes: self
                .backend_min_throughput_bytes
                .or(base.backend_min_throughput_bytes),
            s3_region: self.s3_region.or(base.s3_region),
            s3_endpoint: self.s3_endpoint.or(base.s3_endpoint),
            s3_access_key_id: self.s3_access_key_id.or(base.s3_access_key_id),
            credentials_source: self.credentials_source.or(base.credentials_source),
            s3_secret_access_key: self.s3_secret_access_key.or(base.s3_secret_access_key),
            s3_session_token: self.s3_session_token.or(base.s3_session_token),
            gcs_access_key_id: self.gcs_access_key_id.or(base.gcs_access_key_id),
            gcs_secret_access_key: self.gcs_secret_access_key.or(base.gcs_secret_access_key),
            azure_shared_key: self.azure_shared_key.or(base.azure_shared_key),
            broker: Some(BrokerConfig {
                s3_region: broker.s3_region.or(base_broker.s3_region),
                s3_endpoint: broker.s3_endpoint.or(base_broker.s3_endpoint),
                s3_path_style: broker.s3_path_style.or(base_broker.s3_path_style),
                gcs_endpoint: broker.gcs_endpoint.or(base_broker.gcs_endpoint),
                azure_account: broker.azure_account.or(base_broker.azure_account),
                azure_endpoint: broker.azure_endpoint.or(base_broker.azure_endpoint),
                ..BrokerConfig::default()
            }),
            credential_endpoint: broker
                .broker_endpoint
                .or(self.credential_endpoint)
                .or(base_broker.broker_endpoint)
                .or(base.credential_endpoint),
            credential_broker_url: self.credential_broker_url.or(base.credential_broker_url),
            credential_broker_timeout_ms: broker
                .timeout_ms
                .or(self.credential_broker_timeout_ms)
                .or(base_broker.timeout_ms)
                .or(base.credential_broker_timeout_ms),
            credential_broker_request: self
                .credential_broker_request
                .or(base.credential_broker_request),
            s3_path_style: self.s3_path_style.or(base.s3_path_style),
            gcs_endpoint: self.gcs_endpoint.or(base.gcs_endpoint),
            data_plane_rings: self.data_plane_rings.or(base.data_plane_rings),
            data_plane_connections_per_thread: self
                .data_plane_connections_per_thread
                .or(base.data_plane_connections_per_thread),
            rate_limits: self.rate_limits.or(base.rate_limits),
            namespaces: self.namespaces.or(base.namespaces),
            namespace_rules: self.namespace_rules.or(base.namespace_rules),
        }
    }
}

// Generate both the names consumed by environment parsing and the reference schema.
macro_rules! worker_environment {
    ($($name:ident => ConfigVar {
        env: $env:literal, key: $key:literal, default: $default:expr,
        cli: $cli:literal, secret: $secret:literal, help: $help:literal $(,)?
    }),* $(,)?) => {
        /// Worker environment variables and their configuration reference metadata.
        pub const WORKER_ENV_SCHEMA: &[ConfigVar] = &[
            $(ConfigVar {
                env: worker_env::$name, key: $key, default: $default,
                cli: $cli, secret: $secret, help: $help,
            }),*
        ];
        pub(crate) mod worker_env {
            $(pub const $name: &str = $env;)*
        }
    };
}

worker_environment! {
    LISTEN => ConfigVar {
        env: "TALON_WORKER_LISTEN",
        key: "listen",
        default: Some(worker_defaults::LISTEN),
        cli: true,
        secret: false,
        help: "Data-plane bind address.",
    },
    ADVERTISE_ADDR => ConfigVar {
        env: "TALON_WORKER_ADVERTISE_ADDR",
        key: "advertise_addr",
        default: Some("<listen>"),
        cli: true,
        secret: false,
        help: "Routable address advertised to the coordinator.",
    },
    ADMIN_LISTEN => ConfigVar {
        env: "TALON_WORKER_ADMIN_LISTEN",
        key: "admin_listen",
        default: Some(worker_defaults::ADMIN_LISTEN),
        cli: true,
        secret: false,
        help: "Admin HTTP bind address: metrics, health, status.",
    },
    COORDINATOR => ConfigVar {
        env: "TALON_WORKER_COORDINATOR",
        key: "coordinator",
        default: Some(worker_defaults::COORDINATOR),
        cli: true,
        secret: false,
        help: "Coordinator control-plane address to register with.",
    },
    CONTROL_LISTEN => ConfigVar {
        env: "TALON_WORKER_CONTROL_LISTEN",
        key: "control_listen",
        default: None,
        cli: true,
        secret: false,
        help: "Dedicated mTLS control bind address; requires [control_tls].",
    },
    CLUSTER_ID => ConfigVar {
        env: "TALON_WORKER_CLUSTER_ID",
        key: "cluster_id",
        default: Some(worker_defaults::CLUSTER_ID),
        cli: true,
        secret: false,
        help: "Logical cluster advertised in status.",
    },
    NODE_ID => ConfigVar {
        env: "TALON_WORKER_NODE_ID",
        key: "node_id",
        default: Some("<persisted worker_identity or generated ID>"),
        cli: true,
        secret: false,
        help: "Persistent cache-directory identity. An explicit ID must match worker_identity; required when importing a nonempty legacy directory.",
    },
    CONTROL_TLS_CA_CERT_PATH => ConfigVar {
        env: "TALON_WORKER_CONTROL_TLS_CA_CERT_PATH",
        key: "control_tls.ca_cert_path",
        default: None,
        cli: false,
        secret: false,
        help: "PEM CA bundle for the privileged coordinator-worker mTLS channel.",
    },
    CONTROL_TLS_CERT_PATH => ConfigVar {
        env: "TALON_WORKER_CONTROL_TLS_CERT_PATH",
        key: "control_tls.cert_path",
        default: None,
        cli: false,
        secret: false,
        help: "PEM worker certificate chain for the privileged mTLS channel.",
    },
    CONTROL_TLS_KEY_PATH => ConfigVar {
        env: "TALON_WORKER_CONTROL_TLS_KEY_PATH",
        key: "control_tls.key_path",
        default: None,
        cli: false,
        secret: false,
        help: "PEM worker private-key file path; key bytes never enter configuration.",
    },
    CONTROL_TLS_TRUST_DOMAIN => ConfigVar {
        env: "TALON_WORKER_CONTROL_TLS_TRUST_DOMAIN",
        key: "control_tls.trust_domain",
        default: None,
        cli: false,
        secret: false,
        help: "Lowercase DNS trust domain required in peer workload URI SANs.",
    },
    NAMESPACE_POLICY_PATH => ConfigVar {
        env: "TALON_WORKER_NAMESPACE_POLICY_PATH",
        key: "namespace_policy_path",
        default: None,
        cli: false,
        secret: false,
        help: "Mounted static object namespace authorization policy (TOML).",
    },
    HEARTBEAT_INTERVAL_MS => ConfigVar {
        env: "TALON_WORKER_HEARTBEAT_INTERVAL_MS",
        key: "heartbeat_interval_ms",
        default: Some(worker_defaults::text::HEARTBEAT_INTERVAL_MS),
        cli: true,
        secret: false,
        help: "Heartbeat interval (ms); detected control failures have a three-interval grace, capped at 15s.",
    },
    BLOCK_SIZE => ConfigVar {
        env: "TALON_WORKER_BLOCK_SIZE",
        key: "block_size",
        default: Some(worker_defaults::text::BLOCK_SIZE),
        cli: true,
        secret: false,
        help: "Logical block size (bytes).",
    },
    CACHE_DIRS => ConfigVar {
        env: "TALON_WORKER_CACHE_DIRS",
        key: "cache_dirs",
        default: Some(worker_defaults::CACHE_DIRS),
        cli: false,
        secret: false,
        help: "Colon-separated cache directories.",
    },
    RESET_INCOMPATIBLE_CACHE => ConfigVar {
        env: "TALON_WORKER_RESET_INCOMPATIBLE_CACHE",
        key: "reset_incompatible_cache",
        default: Some(worker_defaults::text::RESET_INCOMPATIBLE_CACHE),
        cli: true,
        secret: false,
        help: "On incompatible cache geometry, layout, or metadata format, delete cached data and metadata in the first cache directory and start with an empty cache. Preserve the persisted Worker ID, including across interrupted resets, and update its cache geometry after cleanup. A conflicting explicit node_id, cluster mismatch, or invalid Worker identity aborts startup without deleting data and requires operator intervention. Compatible caches are retained. Keeps the directory lock and filesystem lost+found directory; does not change coordinator membership or origin data. Lock, permission, capacity and ordinary I/O failures still abort startup. Interrupted resets require this option to finish. Destructive; enabled by default. Set false to reject incompatible cache state without clearing it.",
    },
    CAPACITY_BYTES => ConfigVar {
        env: "TALON_WORKER_CAPACITY_BYTES",
        key: "capacity_bytes",
        default: Some(worker_defaults::text::CAPACITY_BYTES),
        cli: false,
        secret: false,
        help: "Worker cache capacity (bytes). Startup fails if this exceeds the total filesystem capacity of the first cache directory (the active cache root), or if capacity cannot be queried. This checks total size, not free space or per-directory quotas; leave headroom for metadata and other files.",
    },
    WHOLE_FD_CACHE_CAPACITY => ConfigVar { env: "TALON_WORKER_WHOLE_FD_CACHE_CAPACITY", key: "whole_fd_cache_capacity", default: Some(worker_defaults::text::WHOLE_FD_CACHE_CAPACITY), cli: false, secret: false, help: "Worker-wide whole-block cached FD limit shared by all namespaces; 0 disables caching. Startup-only; active readers and sockets need additional FDs." },
    PAGE_FD_CACHE_CAPACITY => ConfigVar { env: "TALON_WORKER_PAGE_FD_CACHE_CAPACITY", key: "page_fd_cache_capacity", default: Some(worker_defaults::text::PAGE_FD_CACHE_CAPACITY), cli: false, secret: false, help: "Worker-wide paged cached FD limit shared by all namespaces; 0 disables caching. Startup-only; active readers and sockets need additional FDs." },
    BACKGROUND_TASK_CONCURRENCY => ConfigVar { env: "TALON_WORKER_BACKGROUND_TASK_CONCURRENCY", key: "background_task_concurrency", default: Some(worker_defaults::text::BACKGROUND_TASK_CONCURRENCY), cli: false, secret: false, help: "Maximum concurrently running background maintenance tasks." },
    BACKGROUND_IO_CONCURRENCY => ConfigVar { env: "TALON_WORKER_BACKGROUND_IO_CONCURRENCY", key: "background_io_concurrency", default: Some(worker_defaults::text::BACKGROUND_IO_CONCURRENCY), cli: false, secret: false, help: "Shared local disk I/O concurrency for background maintenance, including page and Small Store GC. Page GC pays deletion charges before taking an I/O slot." },
    BACKGROUND_SCAN_BATCH_SIZE => ConfigVar { env: "TALON_WORKER_BACKGROUND_SCAN_BATCH_SIZE", key: "background_scan_batch_size", default: Some(worker_defaults::text::BACKGROUND_SCAN_BATCH_SIZE), cli: false, secret: false, help: "Maximum entries scanned per watermark eviction or stale GC batch." },
    BACKGROUND_DELETE_BATCH_SIZE => ConfigVar { env: "TALON_WORKER_BACKGROUND_DELETE_BATCH_SIZE", key: "background_delete_batch_size", default: Some(worker_defaults::text::BACKGROUND_DELETE_BATCH_SIZE), cli: false, secret: false, help: "Maximum deletion candidates per watermark eviction or stale GC batch." },
    BACKGROUND_IO_MAX_MB_PER_SEC => ConfigVar { env: "TALON_WORKER_BACKGROUND_IO_MAX_MB_PER_SEC", key: "background_io_max_mb_per_sec", default: Some(worker_defaults::text::BACKGROUND_IO_MAX_MB_PER_SEC), cli: false, secret: false, help: "Shared background disk read/write MB/s (decimal); zero disables throttling." },
    BACKGROUND_DELETE_MAX_PER_SEC => ConfigVar { env: "TALON_WORKER_BACKGROUND_DELETE_MAX_PER_SEC", key: "background_delete_max_per_sec", default: Some(worker_defaults::text::BACKGROUND_DELETE_MAX_PER_SEC), cli: false, secret: false, help: "Shared background deletion work items per second; zero disables throttling." },
    STALE_GC_ENABLED => ConfigVar { env: "TALON_WORKER_STALE_GC_ENABLED", key: "stale_gc_enabled", default: Some(worker_defaults::text::STALE_GC_ENABLED), cli: false, secret: false, help: "Check blocks idle over 24 hours for deleted backend objects; cache successful checks for 24 hours." },
    STALE_GC_HEAD_CONCURRENCY => ConfigVar { env: "TALON_WORKER_STALE_GC_HEAD_CONCURRENCY", key: "stale_gc_head_concurrency", default: Some(worker_defaults::text::STALE_GC_HEAD_CONCURRENCY), cli: false, secret: false, help: "Maximum concurrent backend HEAD checks in stale GC." },
    STALE_GC_HEAD_MAX_PER_SEC => ConfigVar { env: "TALON_WORKER_STALE_GC_HEAD_MAX_PER_SEC", key: "stale_gc_head_max_per_sec", default: Some(worker_defaults::text::STALE_GC_HEAD_MAX_PER_SEC), cli: false, secret: false, help: "Backend HEAD requests per second for stale GC; zero disables throttling." },
    ASYNC_EVICTION_ENABLED => ConfigVar { env: "TALON_WORKER_ASYNC_EVICTION_ENABLED", key: "async_eviction_enabled", default: Some(worker_defaults::text::ASYNC_EVICTION_ENABLED), cli: false, secret: false, help: "Enable background eviction at cache occupancy watermarks." },
    ASYNC_EVICTION_HIGH_WATERMARK => ConfigVar { env: "TALON_WORKER_ASYNC_EVICTION_HIGH_WATERMARK", key: "async_eviction_high_watermark", default: Some(worker_defaults::text::ASYNC_EVICTION_HIGH_WATERMARK), cli: false, secret: false, help: "Start background eviction at this fraction of capacity_bytes." },
    ASYNC_EVICTION_LOW_WATERMARK => ConfigVar { env: "TALON_WORKER_ASYNC_EVICTION_LOW_WATERMARK", key: "async_eviction_low_watermark", default: Some(worker_defaults::text::ASYNC_EVICTION_LOW_WATERMARK), cli: false, secret: false, help: "Stop background eviction at or below this fraction of capacity_bytes." },
    ASYNC_EVICTION_CHECK_INTERVAL_MINUTES => ConfigVar { env: "TALON_WORKER_ASYNC_EVICTION_CHECK_INTERVAL_MINUTES", key: "async_eviction_check_interval_minutes", default: Some(worker_defaults::text::ASYNC_EVICTION_CHECK_INTERVAL_MINUTES), cli: false, secret: false, help: "Background cache occupancy check interval in minutes." },
    L1_CAPACITY_BYTES => ConfigVar {
        env: "TALON_WORKER_L1_CAPACITY_BYTES",
        key: "l1_capacity_bytes",
        default: Some(worker_defaults::text::L1_CAPACITY_BYTES),
        cli: false,
        secret: false,
        help: "L1 DRAM cache capacity in bytes; 0 disables L1.",
    },
    L1_PAGE_SIZE_BYTES => ConfigVar {
        env: "TALON_WORKER_L1_PAGE_SIZE_BYTES",
        key: "l1_page_size_bytes",
        default: Some(worker_defaults::text::L1_PAGE_SIZE_BYTES),
        cli: false,
        secret: false,
        help: "Fixed L1 DRAM page size in bytes.",
    },
    L2_PAGE_SIZE_BYTES => ConfigVar {
        env: "TALON_WORKER_L2_PAGE_SIZE_BYTES",
        key: "l2_page_size_bytes",
        default: Some(worker_defaults::text::L2_PAGE_SIZE_BYTES),
        cli: false,
        secret: false,
        help: "L2 page size in bytes; 0 keeps whole-block L2, non-zero enables paged L2.",
    },
    SMALL_OBJECT_THRESHOLD_BYTES => ConfigVar { env: "TALON_WORKER_SMALL_OBJECT_THRESHOLD_BYTES", key: "small_object_threshold_bytes", default: Some(worker_defaults::text::SMALL_OBJECT_THRESHOLD_BYTES), cli: false, secret: false, help: "Upper exclusive object size for packed storage. Zero disables the engine. Changing this value makes existing routing incompatible; reset_incompatible_cache controls whether startup clears it." },
    SMALL_OBJECT_SEGMENT_BYTES => ConfigVar { env: "TALON_WORKER_SMALL_OBJECT_SEGMENT_BYTES", key: "small_object_segment_bytes", default: Some(worker_defaults::text::SMALL_OBJECT_SEGMENT_BYTES), cli: false, secret: false, help: "Target packed segment size, including its index." },
    OWNERSHIP_GC_ENABLED => ConfigVar { env: "TALON_WORKER_OWNERSHIP_GC_ENABLED", key: "ownership_gc_enabled", default: Some(worker_defaults::text::OWNERSHIP_GC_ENABLED), cli: false, secret: false, help: "Reclaim misplaced cache blocks on membership changes and hourly admission checks." },
    OWNERSHIP_GC_REPLICAS => ConfigVar { env: "TALON_WORKER_OWNERSHIP_GC_REPLICAS", key: "ownership_gc_replicas", default: Some(worker_defaults::text::OWNERSHIP_GC_REPLICAS), cli: false, secret: false, help: "Number of placement candidates to retain; must cover every reader replica count." },
    PAGE_TTI_HOURS => ConfigVar { env: "TALON_WORKER_PAGE_TTI_HOURS", key: "page_tti_hours", default: Some(worker_defaults::text::PAGE_TTI_HOURS), cli: false, secret: false, help: "Page time to idle in hours; 0 disables idle expiration." },
    PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES => ConfigVar { env: "TALON_WORKER_PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES", key: "page_access_checkpoint_interval_minutes", default: Some(worker_defaults::text::PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES), cli: false, secret: false, help: "Dirty page access checkpoint interval in minutes." },
    PAGE_GC_INTERVAL_MINUTES => ConfigVar { env: "TALON_WORKER_PAGE_GC_INTERVAL_MINUTES", key: "page_gc_interval_minutes", default: Some(worker_defaults::text::PAGE_GC_INTERVAL_MINUTES), cli: false, secret: false, help: "Delay between complete page GC passes in minutes." },
    FILE_CLEANUP_INTERVAL_HOURS => ConfigVar { env: "TALON_WORKER_FILE_CLEANUP_INTERVAL_HOURS", key: "file_cleanup_interval_hours", default: Some(worker_defaults::text::FILE_CLEANUP_INTERVAL_HOURS), cli: false, secret: false, help: "Delay between complete file cleanup passes in hours, independent of page GC." },
    PAGE_GC_SCAN_BATCH_SIZE => ConfigVar { env: "TALON_WORKER_PAGE_GC_SCAN_BATCH_SIZE", key: "page_gc_scan_batch_size", default: Some(worker_defaults::text::PAGE_GC_SCAN_BATCH_SIZE), cli: false, secret: false, help: "Maximum entries per watermark eviction or stale GC batch; does not limit page GC or file cleanup." },
    PAGE_GC_DELETE_BATCH_SIZE => ConfigVar { env: "TALON_WORKER_PAGE_GC_DELETE_BATCH_SIZE", key: "page_gc_delete_batch_size", default: Some(worker_defaults::text::PAGE_GC_DELETE_BATCH_SIZE), cli: false, secret: false, help: "Maximum deletion candidates per watermark eviction or stale GC batch; does not limit page GC or file cleanup." },
    PAGE_GC_IO_CONCURRENCY => ConfigVar { env: "TALON_WORKER_PAGE_GC_IO_CONCURRENCY", key: "page_gc_io_concurrency", default: Some(worker_defaults::text::PAGE_GC_IO_CONCURRENCY), cli: false, secret: false, help: "Maximum concurrent deletion tasks within a page GC batch. This also sizes the fallback I/O semaphore for runtimes without a shared background budget." },
    PAGED_MISS_RUN_CONCURRENCY => ConfigVar {
        env: "TALON_WORKER_PAGED_MISS_RUN_CONCURRENCY",
        key: "paged_miss_run_concurrency",
        default: Some(worker_defaults::text::PAGED_MISS_RUN_CONCURRENCY),
        cli: false,
        secret: false,
        help: "Maximum independent paged-miss runs fetched concurrently per read.",
    },
    LOAD_INFLIGHT_BYTES => ConfigVar {
        env: "TALON_WORKER_LOAD_INFLIGHT_BYTES",
        key: "load_inflight_bytes",
        default: Some(worker_defaults::text::LOAD_INFLIGHT_BYTES),
        cli: false,
        secret: false,
        help: "Worker-wide LOAD payload byte budget through cache commit; excludes L1 and transport overhead. Must fit one L2 page in paged mode or one block in whole-block mode.",
    },
    BACKEND => ConfigVar {
        env: "TALON_WORKER_BACKEND",
        key: "backend",
        default: Some(worker_defaults::BACKEND),
        cli: false,
        secret: false,
        help: "Object-store backend and default Broker IAM cloud. Accepts `aws` or `s3`, `gcs` or `gcp`, `az`, `azure` or `blob`, `oss` or `ali`, and `cos` or `tc`.",
    },
    AZURE_ACCOUNT => ConfigVar {
        env: "TALON_WORKER_AZURE_ACCOUNT",
        key: "azure_account",
        default: None,
        cli: false,
        secret: false,
        help: "Azure blob storage account name (required to serve data).",
    },
    AZURE_ENDPOINT => ConfigVar {
        env: "TALON_WORKER_AZURE_ENDPOINT",
        key: "azure_endpoint",
        default: None,
        cli: false,
        secret: false,
        help: "Azure endpoint host override (emulator/proxy); enables path-style addressing.",
    },
    BACKEND_DELAY_MS => ConfigVar {
        env: "TALON_WORKER_BACKEND_DELAY_MS",
        key: "backend_delay_ms",
        default: None,
        cli: false,
        secret: false,
        help: "Synthetic base backend latency in ms (test/latency lab).",
    },
    BACKEND_JITTER_MS => ConfigVar {
        env: "TALON_WORKER_BACKEND_JITTER_MS",
        key: "backend_jitter_ms",
        default: None,
        cli: false,
        secret: false,
        help: "Synthetic per-request latency jitter upper bound in ms (test/latency lab).",
    },
    BACKEND_THROUGHPUT_BYTES => ConfigVar {
        env: "TALON_WORKER_BACKEND_THROUGHPUT_BYTES",
        key: "backend_throughput_bytes",
        default: None,
        cli: false,
        secret: false,
        help: "Synthetic backend bandwidth ceiling in bytes/sec (test/latency lab).",
    },
    BACKEND_MAX_RETRIES => ConfigVar {
        env: "TALON_WORKER_BACKEND_MAX_RETRIES",
        key: "backend_max_retries",
        default: Some(worker_defaults::text::BACKEND_MAX_RETRIES),
        cli: false,
        secret: false,
        help: "Retries after the first attempt for a transient backend failure (0 disables).",
    },
    BACKEND_RETRY_BASE_MS => ConfigVar {
        env: "TALON_WORKER_BACKEND_RETRY_BASE_MS",
        key: "backend_retry_base_ms",
        default: Some(worker_defaults::text::BACKEND_RETRY_BASE_MS),
        cli: false,
        secret: false,
        help: "Exponential backoff base in ms; the wait is jittered over [0, base * 2^attempt].",
    },
    BACKEND_RETRY_MAX_DELAY_MS => ConfigVar {
        env: "TALON_WORKER_BACKEND_RETRY_MAX_DELAY_MS",
        key: "backend_retry_max_delay_ms",
        default: Some(worker_defaults::text::BACKEND_RETRY_MAX_DELAY_MS),
        cli: false,
        secret: false,
        help: "Ceiling on a single backoff wait in ms; also clamps an origin Retry-After hint.",
    },
    BACKEND_TIMEOUT_FLOOR_MS => ConfigVar {
        env: "TALON_WORKER_BACKEND_TIMEOUT_FLOOR_MS",
        key: "backend_timeout_floor_ms",
        default: Some(worker_defaults::text::BACKEND_TIMEOUT_FLOOR_MS),
        cli: false,
        secret: false,
        help: "Fixed part of the per-attempt backend deadline in ms (connect + first byte).",
    },
    BACKEND_MIN_THROUGHPUT_BYTES => ConfigVar {
        env: "TALON_WORKER_BACKEND_MIN_THROUGHPUT_BYTES",
        key: "backend_min_throughput_bytes",
        default: Some(worker_defaults::text::BACKEND_MIN_THROUGHPUT_BYTES),
        cli: false,
        secret: false,
        help: "Throughput floor in bytes/sec used to extend the deadline by transfer size (0 = flat).",
    },
    DATA_PLANE_RINGS => ConfigVar {
        env: "TALON_WORKER_DATA_PLANE_RINGS",
        key: "data_plane_rings",
        default: Some(worker_defaults::text::DATA_PLANE_RINGS),
        cli: true,
        secret: false,
        help: "io_uring rings for the data plane; 0 = one per core. Falls back to Tokio if io_uring is unavailable.",
    },
    DATA_PLANE_CONNECTIONS_PER_THREAD => ConfigVar {
        env: "TALON_WORKER_DATA_PLANE_CONNECTIONS_PER_THREAD",
        key: "data_plane_connections_per_thread",
        default: Some(worker_defaults::text::DATA_PLANE_CONNECTIONS_PER_THREAD),
        cli: true,
        secret: false,
        help: "Worker-global connection budget per data-plane thread. Total capacity is this value times the resolved io_uring ring count, or the Tokio worker-thread count on fallback. Includes idle connections; must be greater than zero.",
    },
    S3_REGION => ConfigVar {
        env: "TALON_WORKER_S3_REGION",
        key: "s3_region",
        default: None,
        cli: false,
        secret: false,
        help: "Storage region for S3 and S3-compatible backends.",
    },
    S3_ENDPOINT => ConfigVar {
        env: "TALON_WORKER_S3_ENDPOINT",
        key: "s3_endpoint",
        default: None,
        cli: false,
        secret: false,
        help: "S3 endpoint host override (MinIO/LocalStack); http:// selects plaintext.",
    },
    S3_ACCESS_KEY_ID => ConfigVar {
        env: "TALON_WORKER_S3_ACCESS_KEY_ID",
        key: "s3_access_key_id",
        default: None,
        cli: false,
        secret: true,
        help: "S3 access key identifier. Accepted in ordinary TOML and via the environment. For watched configuration, supply it through a Secret in the environment.",
    },
    S3_PATH_STYLE => ConfigVar {
        env: "TALON_WORKER_S3_PATH_STYLE",
        key: "s3_path_style",
        default: None,
        cli: false,
        secret: false,
        help: "S3 path-style addressing (true for most S3-compatible emulators).",
    },
    GCS_ENDPOINT => ConfigVar {
        env: "TALON_WORKER_GCS_ENDPOINT",
        key: "gcs_endpoint",
        default: None,
        cli: false,
        secret: false,
        help: "GCS endpoint host override (fake-gcs-server); http:// selects plaintext.",
    },
    S3_SECRET_ACCESS_KEY => ConfigVar {
        env: "TALON_WORKER_S3_SECRET_ACCESS_KEY",
        key: "s3_secret_access_key",
        default: None,
        cli: false,
        secret: true,
        help: "S3 secret access key. Accepted in ordinary TOML and via the environment. For watched configuration, supply it through a Secret in the environment.",
    },
    S3_SESSION_TOKEN => ConfigVar {
        env: "TALON_WORKER_S3_SESSION_TOKEN",
        key: "s3_session_token",
        default: None,
        cli: false,
        secret: true,
        help: "S3 STS session token. Accepted in ordinary TOML and via the environment. For watched configuration, supply it through a Secret in the environment.",
    },
    GCS_BEARER_TOKEN => ConfigVar {
        env: "TALON_WORKER_GCS_BEARER_TOKEN",
        key: "(env only)",
        default: None,
        cli: false,
        secret: true,
        help: "GCS OAuth2 bearer token.",
    },
    AZURE_SAS => ConfigVar {
        env: "TALON_WORKER_AZURE_SAS",
        key: "(env only)",
        default: None,
        cli: false,
        secret: true,
        help: "Azure SAS token.",
    },
    CREDENTIAL_ENDPOINT => ConfigVar {
        env: "TALON_WORKER_CREDENTIAL_ENDPOINT",
        key: "broker.broker_endpoint",
        default: None,
        cli: false,
        secret: true,
        help: "Full HTTP(S) Broker URL for requests without their own Broker URL. Requests without Broker parameters use Pod IAM. Accepts the top-level credential_endpoint alias. A watched Worker config can replace an existing URL. Enabling or disabling the default Broker requires a restart.",
    },
    CREDENTIAL_BROKER_TIMEOUT_MS => ConfigVar {
        env: "TALON_CREDENTIAL_BROKER_TIMEOUT_MS",
        key: "broker.timeout_ms",
        default: Some(worker_defaults::text::BROKER_REQUEST_TIMEOUT_MS),
        cli: false,
        secret: false,
        help: "Positive per-attempt Broker credential exchange timeout in ms. Accepts the top-level credential_broker_timeout_ms alias. Storage I/O timeouts are configured separately.",
    },
    BUCKETS => ConfigVar {
        env: "TALON_WORKER_BUCKETS",
        key: "buckets",
        default: None,
        cli: false,
        secret: true,
        help: "Explicit bucket origins. Use `[[buckets]]` in ordinary TOML or a JSON array in the environment. Watched TOML accepts `[[buckets]]` entries without credentials. To configure per-bucket credentials with watched configuration, supply the complete bucket list as JSON through a Secret in the environment.",
    },
    ORIGIN_CREDENTIALS_SOURCE => ConfigVar {
        env: "TALON_ORIGIN_CREDENTIALS_SOURCE",
        key: "credentials_source",
        default: None,
        cli: false,
        secret: false,
        help: "Origin credential source: aksk, iam, or broker.",
    },
    GCS_ACCESS_KEY_ID => ConfigVar {
        env: "TALON_WORKER_GCS_ACCESS_KEY_ID",
        key: "gcs_access_key_id",
        default: None,
        cli: false,
        secret: true,
        help: "GCS HMAC access key identifier. Accepted in ordinary TOML and via the environment. For watched configuration, supply it through a Secret in the environment.",
    },
    GCS_SECRET_ACCESS_KEY => ConfigVar {
        env: "TALON_WORKER_GCS_SECRET_ACCESS_KEY",
        key: "gcs_secret_access_key",
        default: None,
        cli: false,
        secret: true,
        help: "GCS HMAC secret access key. Accepted in ordinary TOML and via the environment. For watched configuration, supply it through a Secret in the environment.",
    },
    AZURE_SHARED_KEY => ConfigVar {
        env: "TALON_WORKER_AZURE_SHARED_KEY",
        key: "azure_shared_key",
        default: None,
        cli: false,
        secret: true,
        help: "Base64 Azure Storage Shared Key. Accepted in ordinary TOML and via the environment. For watched configuration, supply it through a Secret in the environment.",
    },
    CREDENTIAL_BROKER_URL => ConfigVar {
        env: "TALON_CREDENTIAL_BROKER_URL",
        key: "credential_broker_url",
        default: None,
        cli: false,
        secret: true,
        help: "Credential exchange URL for a legacy origin or explicit bucket. Accepted in ordinary TOML and via the environment. For watched configuration, supply it through a Secret in the environment.",
    },
    CREDENTIAL_BROKER_REQUEST => ConfigVar {
        env: "TALON_CREDENTIAL_BROKER_REQUEST",
        key: "credential_broker_request",
        default: None,
        cli: false,
        secret: true,
        help: "Credential exchange request for a legacy origin or explicit bucket. Use a table in ordinary TOML or JSON in the environment. For watched configuration, supply it through a Secret in the environment.",
    },
}

/// Environment-only settings read before Worker data-plane startup.
pub mod worker_startup {
    use super::ConfigVar;

    pub const CONFIG: &str = "TALON_WORKER_CONFIG";
    pub const FORCE_TOKIO_DATA_PLANE: &str = "TALON_WORKER_FORCE_TOKIO_DATA_PLANE";
    pub const ORIGIN_IO: &str = "TALON_WORKER_ORIGIN_IO";
    pub const ORIGIN_TLS: &str = "TALON_WORKER_ORIGIN_TLS";
    pub const ORIGIN_TLS_MIN_VERSION: &str = "TALON_WORKER_ORIGIN_TLS_MIN_VERSION";
    pub const ORIGIN_TLS_ENDPOINT_MIN_VERSIONS: &str =
        "TALON_WORKER_ORIGIN_TLS_ENDPOINT_MIN_VERSIONS";

    pub const DEFAULT_ORIGIN_IO: &str = "uring";
    pub const DEFAULT_ORIGIN_TLS: &str = "auto";
    pub const DEFAULT_ORIGIN_TLS_MIN_VERSION: &str = "1.2";
    pub const DEFAULT_ORIGIN_TLS_ENDPOINT_MIN_VERSIONS: &str = "{}";

    pub const SCHEMA: &[ConfigVar] = &[
        setting(CONFIG, None, "Path to the shared startup and watched TOML file. Takes precedence over the legacy --config file selection."),
        setting(FORCE_TOKIO_DATA_PLANE, Some("false"), "Pin the Tokio data plane with 1 or true. Requires origin I/O to use tokio."),
        setting(ORIGIN_IO, Some(DEFAULT_ORIGIN_IO), "Origin transport: uring or tokio. The uring mode requires the native Monoio data plane."),
        setting(ORIGIN_TLS, Some(DEFAULT_ORIGIN_TLS), "Origin TLS implementation: auto, rustls or ktls. The ktls mode requires uring."),
        setting(ORIGIN_TLS_MIN_VERSION, Some(DEFAULT_ORIGIN_TLS_MIN_VERSION), "Minimum origin TLS version. A custom minimum requires uring."),
        setting(ORIGIN_TLS_ENDPOINT_MIN_VERSIONS, Some(DEFAULT_ORIGIN_TLS_ENDPOINT_MIN_VERSIONS), "JSON map of per-endpoint TLS minimum versions. Endpoint overrides require uring."),
    ];

    const fn setting(
        env: &'static str,
        default: Option<&'static str>,
        help: &'static str,
    ) -> ConfigVar {
        ConfigVar {
            env,
            key: "(env only)",
            default,
            cli: false,
            secret: false,
            help,
        }
    }
}

impl WorkerConfigPatch {
    /// Parse a patch from a TOML config-file string.
    pub fn from_toml(s: &str) -> Result<Self> {
        toml::from_str(s).map_err(|e: toml::de::Error| {
            // TOML diagnostics include source snippets and may echo secret values
            // even for type errors. Keep only the location, never the diagnostic.
            let location = e
                .span()
                .map(|span| format!(" at bytes {}..{}", span.start, span.end))
                .unwrap_or_default();
            Error::Other(format!(
                "invalid config file{location}: invalid TOML syntax or field"
            ))
        })
    }

    /// Read a patch from a TOML file path. A missing file yields an empty patch.
    pub fn from_file(path: &std::path::Path) -> Result<Self> {
        match std::fs::read_to_string(path) {
            Ok(s) => Self::from_toml(&s),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e.into()),
        }
    }

    /// Assemble a patch from `TALON_WORKER_*` environment variables.
    ///
    /// Recognized keys include `TALON_WORKER_LISTEN`,
    /// `TALON_WORKER_ADMIN_LISTEN`, `TALON_WORKER_COORDINATOR`,
    /// `TALON_WORKER_CLUSTER_ID`, `TALON_WORKER_NODE_ID`,
    /// `TALON_WORKER_HEARTBEAT_INTERVAL_MS`, `TALON_WORKER_BLOCK_SIZE`,
    /// `TALON_WORKER_CACHE_DIRS` (`:`-separated), and
    /// `TALON_WORKER_CAPACITY_BYTES`, and `TALON_WORKER_AZURE_ACCOUNT`.
    pub fn from_env() -> Result<Self> {
        Self::from_env_with(|k| std::env::var(k).ok())
    }

    /// Like [`from_env`](Self::from_env) but with an injectable lookup, for
    /// tests.
    pub fn from_env_with(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let get_credential = |key: &str| get(key).filter(|value| !value.is_empty());
        let parse_u32 = |v: String, k: &str| {
            v.parse::<u32>()
                .map_err(|_| Error::Other(format!("{k}: invalid u32: {v:?}")))
        };
        let parse_u64 = |v: String, k: &str| {
            v.parse::<u64>()
                .map_err(|_| Error::Other(format!("{k}: invalid u64: {v:?}")))
        };
        let parse_usize = |v: String, k: &str| {
            v.parse::<usize>()
                .map_err(|_| Error::Other(format!("{k}: invalid usize: {v:?}")))
        };
        let parse_f64 = |v: String, k: &str| {
            v.parse::<f64>()
                .map_err(|_| Error::Other(format!("{k}: invalid f64: {v:?}")))
        };
        let parse_bool = |v: String, k: &str| {
            parse_bool_value(&v).ok_or_else(|| Error::Other(format!("{k}: invalid bool: {v:?}")))
        };
        Ok(Self {
            listen: get(worker_env::LISTEN),
            advertise_addr: get(worker_env::ADVERTISE_ADDR),
            admin_listen: get(worker_env::ADMIN_LISTEN),
            coordinator: get(worker_env::COORDINATOR),
            control_listen: get(worker_env::CONTROL_LISTEN),
            cluster_id: get(worker_env::CLUSTER_ID),
            node_id: get(worker_env::NODE_ID),
            control_tls: optional_control_tls_patch(
                get(worker_env::CONTROL_TLS_CA_CERT_PATH),
                get(worker_env::CONTROL_TLS_CERT_PATH),
                get(worker_env::CONTROL_TLS_KEY_PATH),
                get(worker_env::CONTROL_TLS_TRUST_DOMAIN),
            ),
            namespace_policy_path: get(worker_env::NAMESPACE_POLICY_PATH).map(PathBuf::from),
            heartbeat_interval_ms: get(worker_env::HEARTBEAT_INTERVAL_MS)
                .map(|v| parse_u64(v, worker_env::HEARTBEAT_INTERVAL_MS))
                .transpose()?,
            block_size: get(worker_env::BLOCK_SIZE)
                .map(|v| parse_u32(v, worker_env::BLOCK_SIZE))
                .transpose()?,
            cache_dirs: get(worker_env::CACHE_DIRS)
                .map(|v| v.split(':').map(PathBuf::from).collect()),
            reset_incompatible_cache: get(worker_env::RESET_INCOMPATIBLE_CACHE)
                .map(|v| parse_bool(v, worker_env::RESET_INCOMPATIBLE_CACHE))
                .transpose()?,
            capacity_bytes: get(worker_env::CAPACITY_BYTES)
                .map(|v| parse_u64(v, worker_env::CAPACITY_BYTES))
                .transpose()?,
            background_task_concurrency: get(worker_env::BACKGROUND_TASK_CONCURRENCY)
                .map(|v| parse_usize(v, worker_env::BACKGROUND_TASK_CONCURRENCY))
                .transpose()?,
            background_io_concurrency: get(worker_env::BACKGROUND_IO_CONCURRENCY)
                .map(|v| parse_usize(v, worker_env::BACKGROUND_IO_CONCURRENCY))
                .transpose()?,
            background_scan_batch_size: get(worker_env::BACKGROUND_SCAN_BATCH_SIZE)
                .map(|v| parse_usize(v, worker_env::BACKGROUND_SCAN_BATCH_SIZE))
                .transpose()?,
            background_delete_batch_size: get(worker_env::BACKGROUND_DELETE_BATCH_SIZE)
                .map(|v| parse_usize(v, worker_env::BACKGROUND_DELETE_BATCH_SIZE))
                .transpose()?,
            background_io_max_mb_per_sec: get(worker_env::BACKGROUND_IO_MAX_MB_PER_SEC)
                .map(|v| parse_u64(v, worker_env::BACKGROUND_IO_MAX_MB_PER_SEC))
                .transpose()?,
            background_delete_max_per_sec: get(worker_env::BACKGROUND_DELETE_MAX_PER_SEC)
                .map(|v| parse_u64(v, worker_env::BACKGROUND_DELETE_MAX_PER_SEC))
                .transpose()?,
            stale_gc_head_max_per_sec: get(worker_env::STALE_GC_HEAD_MAX_PER_SEC)
                .map(|v| parse_u64(v, worker_env::STALE_GC_HEAD_MAX_PER_SEC))
                .transpose()?,
            stale_gc_head_concurrency: get(worker_env::STALE_GC_HEAD_CONCURRENCY)
                .map(|v| parse_usize(v, worker_env::STALE_GC_HEAD_CONCURRENCY))
                .transpose()?,
            stale_gc_enabled: get(worker_env::STALE_GC_ENABLED)
                .map(|v| parse_bool(v, worker_env::STALE_GC_ENABLED))
                .transpose()?,
            async_eviction_enabled: get(worker_env::ASYNC_EVICTION_ENABLED)
                .map(|v| parse_bool(v, worker_env::ASYNC_EVICTION_ENABLED))
                .transpose()?,
            async_eviction_high_watermark: get(worker_env::ASYNC_EVICTION_HIGH_WATERMARK)
                .map(|v| parse_f64(v, worker_env::ASYNC_EVICTION_HIGH_WATERMARK))
                .transpose()?,
            async_eviction_low_watermark: get(worker_env::ASYNC_EVICTION_LOW_WATERMARK)
                .map(|v| parse_f64(v, worker_env::ASYNC_EVICTION_LOW_WATERMARK))
                .transpose()?,
            async_eviction_check_interval_minutes: get(
                worker_env::ASYNC_EVICTION_CHECK_INTERVAL_MINUTES,
            )
            .map(|v| parse_u64(v, worker_env::ASYNC_EVICTION_CHECK_INTERVAL_MINUTES))
            .transpose()?,
            whole_fd_cache_capacity: get(worker_env::WHOLE_FD_CACHE_CAPACITY)
                .map(|v| parse_usize(v, worker_env::WHOLE_FD_CACHE_CAPACITY))
                .transpose()?,
            page_fd_cache_capacity: get(worker_env::PAGE_FD_CACHE_CAPACITY)
                .map(|v| parse_usize(v, worker_env::PAGE_FD_CACHE_CAPACITY))
                .transpose()?,
            l1_capacity_bytes: get(worker_env::L1_CAPACITY_BYTES)
                .map(|v| parse_u64(v, worker_env::L1_CAPACITY_BYTES))
                .transpose()?,
            l1_page_size_bytes: get(worker_env::L1_PAGE_SIZE_BYTES)
                .map(|v| parse_u64(v, worker_env::L1_PAGE_SIZE_BYTES))
                .transpose()?,
            small_object_threshold_bytes: get(worker_env::SMALL_OBJECT_THRESHOLD_BYTES)
                .map(|v| parse_u64(v, worker_env::SMALL_OBJECT_THRESHOLD_BYTES))
                .transpose()?,
            small_object_segment_bytes: get(worker_env::SMALL_OBJECT_SEGMENT_BYTES)
                .map(|v| parse_u64(v, worker_env::SMALL_OBJECT_SEGMENT_BYTES))
                .transpose()?,
            l2_page_size_bytes: get(worker_env::L2_PAGE_SIZE_BYTES)
                .map(|v| parse_u64(v, worker_env::L2_PAGE_SIZE_BYTES))
                .transpose()?,
            paged_miss_run_concurrency: get(worker_env::PAGED_MISS_RUN_CONCURRENCY)
                .map(|v| parse_usize(v, worker_env::PAGED_MISS_RUN_CONCURRENCY))
                .transpose()?,
            ownership_gc_enabled: get(worker_env::OWNERSHIP_GC_ENABLED)
                .map(|v| parse_bool(v, worker_env::OWNERSHIP_GC_ENABLED))
                .transpose()?,
            ownership_gc_replicas: get(worker_env::OWNERSHIP_GC_REPLICAS)
                .map(|v| parse_usize(v, worker_env::OWNERSHIP_GC_REPLICAS))
                .transpose()?,
            load_inflight_bytes: get(worker_env::LOAD_INFLIGHT_BYTES)
                .map(|v| parse_u64(v, worker_env::LOAD_INFLIGHT_BYTES))
                .transpose()?,
            page_tti_hours: get(worker_env::PAGE_TTI_HOURS)
                .map(|v| parse_u64(v, worker_env::PAGE_TTI_HOURS))
                .transpose()?,
            page_access_checkpoint_interval_minutes: get(
                worker_env::PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES,
            )
            .map(|v| parse_u64(v, worker_env::PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES))
            .transpose()?,
            page_gc_interval_minutes: get(worker_env::PAGE_GC_INTERVAL_MINUTES)
                .map(|v| parse_u64(v, worker_env::PAGE_GC_INTERVAL_MINUTES))
                .transpose()?,
            file_cleanup_interval_hours: get(worker_env::FILE_CLEANUP_INTERVAL_HOURS)
                .map(|v| parse_u64(v, worker_env::FILE_CLEANUP_INTERVAL_HOURS))
                .transpose()?,
            page_gc_scan_batch_size: get(worker_env::PAGE_GC_SCAN_BATCH_SIZE)
                .map(|v| parse_usize(v, worker_env::PAGE_GC_SCAN_BATCH_SIZE))
                .transpose()?,
            page_gc_delete_batch_size: get(worker_env::PAGE_GC_DELETE_BATCH_SIZE)
                .map(|v| parse_usize(v, worker_env::PAGE_GC_DELETE_BATCH_SIZE))
                .transpose()?,
            page_gc_io_concurrency: get(worker_env::PAGE_GC_IO_CONCURRENCY)
                .map(|v| parse_usize(v, worker_env::PAGE_GC_IO_CONCURRENCY))
                .transpose()?,
            azure_account: get(worker_env::AZURE_ACCOUNT),
            azure_endpoint: get(worker_env::AZURE_ENDPOINT),
            backend: get(worker_env::BACKEND),
            buckets: get(worker_env::BUCKETS)
                .map(|value| {
                    serde_json::from_str::<Vec<BucketConfig>>(&value).map_err(|error| {
                        // Schema diagnostics can contain secret values or unknown
                        // field names. Report only the input location.
                        Error::Other(format!(
                            "{}: invalid bucket JSON at line {}, column {}",
                            worker_env::BUCKETS,
                            error.line(),
                            error.column()
                        ))
                    })
                })
                .transpose()?,
            s3_region: get(worker_env::S3_REGION),
            s3_endpoint: get(worker_env::S3_ENDPOINT),
            s3_access_key_id: get_credential(worker_env::S3_ACCESS_KEY_ID),
            credentials_source: get_credential(worker_env::ORIGIN_CREDENTIALS_SOURCE),
            s3_secret_access_key: get_credential(worker_env::S3_SECRET_ACCESS_KEY)
                .map(Sensitive::from),
            s3_session_token: get_credential(worker_env::S3_SESSION_TOKEN).map(Sensitive::from),
            gcs_access_key_id: get_credential(worker_env::GCS_ACCESS_KEY_ID),
            gcs_secret_access_key: get_credential(worker_env::GCS_SECRET_ACCESS_KEY)
                .map(Sensitive::from),
            azure_shared_key: get_credential(worker_env::AZURE_SHARED_KEY).map(Sensitive::from),
            broker: None,
            credential_endpoint: get_credential(worker_env::CREDENTIAL_ENDPOINT)
                .map(Sensitive::from),
            credential_broker_timeout_ms: get_credential(worker_env::CREDENTIAL_BROKER_TIMEOUT_MS)
                .map(|value| parse_u64(value, worker_env::CREDENTIAL_BROKER_TIMEOUT_MS))
                .transpose()?,
            credential_broker_url: get_credential(worker_env::CREDENTIAL_BROKER_URL)
                .map(Sensitive::from),
            credential_broker_request: get_credential(worker_env::CREDENTIAL_BROKER_REQUEST)
                .map(|value| {
                    serde_json::from_str::<serde_json::Value>(&value)
                        .map(Sensitive::from)
                        .map_err(|error| {
                            Error::Other(format!(
                                "{}: invalid JSON at line {}, column {}",
                                worker_env::CREDENTIAL_BROKER_REQUEST,
                                error.line(),
                                error.column()
                            ))
                        })
                })
                .transpose()?,
            s3_path_style: get(worker_env::S3_PATH_STYLE)
                .map(|v| parse_bool(v, worker_env::S3_PATH_STYLE))
                .transpose()?,
            gcs_endpoint: get(worker_env::GCS_ENDPOINT),
            backend_delay_ms: get(worker_env::BACKEND_DELAY_MS)
                .map(|v| parse_u64(v, worker_env::BACKEND_DELAY_MS))
                .transpose()?,
            backend_jitter_ms: get(worker_env::BACKEND_JITTER_MS)
                .map(|v| parse_u64(v, worker_env::BACKEND_JITTER_MS))
                .transpose()?,
            data_plane_rings: get(worker_env::DATA_PLANE_RINGS)
                .map(|v| parse_usize(v, worker_env::DATA_PLANE_RINGS))
                .transpose()?,
            data_plane_connections_per_thread: get(worker_env::DATA_PLANE_CONNECTIONS_PER_THREAD)
                .map(|v| parse_usize(v, worker_env::DATA_PLANE_CONNECTIONS_PER_THREAD))
                .transpose()?,
            backend_throughput_bytes: get(worker_env::BACKEND_THROUGHPUT_BYTES)
                .map(|v| parse_u64(v, worker_env::BACKEND_THROUGHPUT_BYTES))
                .transpose()?,
            backend_max_retries: get(worker_env::BACKEND_MAX_RETRIES)
                .map(|v| parse_u32(v, worker_env::BACKEND_MAX_RETRIES))
                .transpose()?,
            backend_retry_base_ms: get(worker_env::BACKEND_RETRY_BASE_MS)
                .map(|v| parse_u64(v, worker_env::BACKEND_RETRY_BASE_MS))
                .transpose()?,
            backend_retry_max_delay_ms: get(worker_env::BACKEND_RETRY_MAX_DELAY_MS)
                .map(|v| parse_u64(v, worker_env::BACKEND_RETRY_MAX_DELAY_MS))
                .transpose()?,
            backend_timeout_floor_ms: get(worker_env::BACKEND_TIMEOUT_FLOOR_MS)
                .map(|v| parse_u64(v, worker_env::BACKEND_TIMEOUT_FLOOR_MS))
                .transpose()?,
            backend_min_throughput_bytes: get(worker_env::BACKEND_MIN_THROUGHPUT_BYTES)
                .map(|v| parse_u64(v, worker_env::BACKEND_MIN_THROUGHPUT_BYTES))
                .transpose()?,
            // The [rate_limits] table is file-only; env does not override it.
            rate_limits: None,
            namespaces: None,
            namespace_rules: None,
        })
    }
}

impl WorkerConfig {
    /// Resolve config across all layers: defaults < file < env < CLI.
    ///
    /// `cli` is the highest-precedence patch (assembled from parsed CLI flags);
    /// `env` and `file` are lower. Any layer may be [`WorkerConfigPatch::default`]
    /// (empty) to skip it.
    pub fn resolve(
        file: WorkerConfigPatch,
        env: WorkerConfigPatch,
        cli: WorkerConfigPatch,
    ) -> Result<Self> {
        Self::resolve_with_policy(file, env, cli, ObjectNamespacePolicy::from_file)
    }

    /// Resolve a configuration using an already-snapshotted namespace policy loader.
    pub fn resolve_with_policy(
        file: WorkerConfigPatch,
        env: WorkerConfigPatch,
        cli: WorkerConfigPatch,
        load_policy: impl FnOnce(&Path) -> Result<ObjectNamespacePolicy>,
    ) -> Result<Self> {
        // Fold highest-first onto lower layers, then onto defaults.
        let merged = cli.merge(env).merge(file);
        let broker = merged.broker.unwrap_or_default();
        let d = WorkerConfig::default();
        let listen = merged.listen.unwrap_or(d.listen);
        let advertise_addr = normalize_worker_advertise_addr(
            merged.advertise_addr.unwrap_or_else(|| listen.clone()),
            &listen,
        );
        let control_tls = merged.control_tls.unwrap_or_default().resolve()?;
        let namespace_policy = merged
            .namespace_policy_path
            .as_deref()
            .map(load_policy)
            .transpose()?;
        let mut cfg = WorkerConfig {
            // Advertise the routable address if set, else fall back to the bind
            // address (issue #118: never silently advertise a wildcard bind).
            advertise_addr,
            listen,
            admin_listen: merged.admin_listen.unwrap_or(d.admin_listen),
            coordinator: merged.coordinator.unwrap_or(d.coordinator),
            control_listen: merged.control_listen.or(d.control_listen),
            cluster_id: merged.cluster_id.unwrap_or(d.cluster_id),
            control_tls,
            namespace_policy,
            namespace_policy_path: merged.namespace_policy_path,
            node_id: merged.node_id.or(d.node_id),
            heartbeat_interval_ms: merged
                .heartbeat_interval_ms
                .unwrap_or(d.heartbeat_interval_ms),
            block_size: merged.block_size.unwrap_or(d.block_size),
            cache_dirs: merged.cache_dirs.unwrap_or(d.cache_dirs),
            reset_incompatible_cache: merged
                .reset_incompatible_cache
                .unwrap_or(d.reset_incompatible_cache),
            capacity_bytes: merged.capacity_bytes.unwrap_or(d.capacity_bytes),
            small_object_segment_bytes: merged
                .small_object_segment_bytes
                .unwrap_or(d.small_object_segment_bytes),
            small_object_threshold_bytes: merged
                .small_object_threshold_bytes
                .unwrap_or(d.small_object_threshold_bytes),
            background_task_concurrency: merged
                .background_task_concurrency
                .unwrap_or(d.background_task_concurrency),
            background_io_concurrency: merged
                .background_io_concurrency
                .unwrap_or(d.background_io_concurrency),
            background_scan_batch_size: merged
                .background_scan_batch_size
                .unwrap_or(d.background_scan_batch_size),
            background_delete_batch_size: merged
                .background_delete_batch_size
                .unwrap_or(d.background_delete_batch_size),
            background_io_max_mb_per_sec: merged
                .background_io_max_mb_per_sec
                .unwrap_or(d.background_io_max_mb_per_sec),
            background_delete_max_per_sec: merged
                .background_delete_max_per_sec
                .unwrap_or(d.background_delete_max_per_sec),
            stale_gc_enabled: merged.stale_gc_enabled.unwrap_or(d.stale_gc_enabled),
            stale_gc_head_concurrency: merged
                .stale_gc_head_concurrency
                .unwrap_or(d.stale_gc_head_concurrency),
            stale_gc_head_max_per_sec: merged
                .stale_gc_head_max_per_sec
                .unwrap_or(d.stale_gc_head_max_per_sec),
            async_eviction_enabled: merged
                .async_eviction_enabled
                .unwrap_or(d.async_eviction_enabled),
            async_eviction_high_watermark: merged
                .async_eviction_high_watermark
                .unwrap_or(d.async_eviction_high_watermark),
            async_eviction_low_watermark: merged
                .async_eviction_low_watermark
                .unwrap_or(d.async_eviction_low_watermark),
            async_eviction_check_interval_minutes: merged
                .async_eviction_check_interval_minutes
                .unwrap_or(d.async_eviction_check_interval_minutes),
            whole_fd_cache_capacity: merged
                .whole_fd_cache_capacity
                .unwrap_or(d.whole_fd_cache_capacity),
            page_fd_cache_capacity: merged
                .page_fd_cache_capacity
                .unwrap_or(d.page_fd_cache_capacity),
            l1_capacity_bytes: merged.l1_capacity_bytes.unwrap_or(d.l1_capacity_bytes),
            l1_page_size_bytes: merged.l1_page_size_bytes.unwrap_or(d.l1_page_size_bytes),
            l2_page_size_bytes: merged.l2_page_size_bytes.unwrap_or(d.l2_page_size_bytes),
            paged_miss_run_concurrency: merged
                .paged_miss_run_concurrency
                .unwrap_or(d.paged_miss_run_concurrency),
            ownership_gc_enabled: merged
                .ownership_gc_enabled
                .unwrap_or(d.ownership_gc_enabled),
            ownership_gc_replicas: merged
                .ownership_gc_replicas
                .unwrap_or(d.ownership_gc_replicas),
            load_inflight_bytes: merged.load_inflight_bytes.unwrap_or(d.load_inflight_bytes),
            page_tti_hours: merged.page_tti_hours.unwrap_or(d.page_tti_hours),
            page_access_checkpoint_interval_minutes: merged
                .page_access_checkpoint_interval_minutes
                .unwrap_or(d.page_access_checkpoint_interval_minutes),
            page_gc_interval_minutes: merged
                .page_gc_interval_minutes
                .unwrap_or(d.page_gc_interval_minutes),
            file_cleanup_interval_hours: merged
                .file_cleanup_interval_hours
                .unwrap_or(d.file_cleanup_interval_hours),
            page_gc_scan_batch_size: merged
                .page_gc_scan_batch_size
                .unwrap_or(d.page_gc_scan_batch_size),
            page_gc_delete_batch_size: merged
                .page_gc_delete_batch_size
                .unwrap_or(d.page_gc_delete_batch_size),
            page_gc_io_concurrency: merged
                .page_gc_io_concurrency
                .unwrap_or(d.page_gc_io_concurrency),
            azure_account: merged.azure_account.or(d.azure_account),
            azure_endpoint: merged.azure_endpoint.or(d.azure_endpoint),
            backend: merged.backend.or(d.backend),
            buckets: merged.buckets.or(d.buckets),
            s3_region: merged.s3_region.or(d.s3_region),
            s3_endpoint: merged.s3_endpoint.or(d.s3_endpoint),
            s3_access_key_id: merged.s3_access_key_id.or(d.s3_access_key_id),
            credentials_source: merged.credentials_source.or(d.credentials_source),
            s3_secret_access_key: merged.s3_secret_access_key.or(d.s3_secret_access_key),
            s3_session_token: merged.s3_session_token.or(d.s3_session_token),
            gcs_access_key_id: merged.gcs_access_key_id.or(d.gcs_access_key_id),
            gcs_secret_access_key: merged.gcs_secret_access_key.or(d.gcs_secret_access_key),
            azure_shared_key: merged.azure_shared_key.or(d.azure_shared_key),
            credential_endpoint: merged.credential_endpoint.or(d.credential_endpoint),
            broker_origin: BucketConfig {
                s3_region: broker.s3_region,
                s3_endpoint: broker.s3_endpoint,
                s3_path_style: broker.s3_path_style,
                gcs_endpoint: broker.gcs_endpoint,
                azure_account: broker.azure_account,
                azure_endpoint: broker.azure_endpoint,
                ..BucketConfig::default()
            },
            credential_broker_url: merged.credential_broker_url.or(d.credential_broker_url),
            credential_broker_timeout_ms: merged
                .credential_broker_timeout_ms
                .or(d.credential_broker_timeout_ms),
            credential_broker_request: merged
                .credential_broker_request
                .or(d.credential_broker_request),
            s3_path_style: merged.s3_path_style.or(d.s3_path_style),
            gcs_endpoint: merged.gcs_endpoint.or(d.gcs_endpoint),
            backend_delay_ms: merged.backend_delay_ms.or(d.backend_delay_ms),
            backend_jitter_ms: merged.backend_jitter_ms.or(d.backend_jitter_ms),
            backend_throughput_bytes: merged
                .backend_throughput_bytes
                .or(d.backend_throughput_bytes),
            backend_max_retries: merged.backend_max_retries.or(d.backend_max_retries),
            backend_retry_base_ms: merged.backend_retry_base_ms.or(d.backend_retry_base_ms),
            backend_retry_max_delay_ms: merged
                .backend_retry_max_delay_ms
                .or(d.backend_retry_max_delay_ms),
            backend_timeout_floor_ms: merged
                .backend_timeout_floor_ms
                .or(d.backend_timeout_floor_ms),
            backend_min_throughput_bytes: merged
                .backend_min_throughput_bytes
                .or(d.backend_min_throughput_bytes),
            data_plane_rings: merged.data_plane_rings.unwrap_or(d.data_plane_rings),
            data_plane_connections_per_thread: merged
                .data_plane_connections_per_thread
                .unwrap_or(d.data_plane_connections_per_thread),
            rate_limits: merged.rate_limits.unwrap_or(d.rate_limits),
            namespaces: merged.namespaces.unwrap_or(d.namespaces),
            namespace_rules: merged.namespace_rules.unwrap_or(d.namespace_rules),
        };
        cfg.rate_limits.apply_namespace_limits(
            &cfg.namespace_rules,
            cfg.namespaces
                .iter()
                .filter_map(|(name, own)| own.rate_limits.map(|limits| (name.as_str(), limits))),
        );
        cfg.validate()?;
        Ok(cfg)
    }

    /// Check this worker's operator-owned grant for a privileged namespace.
    ///
    /// No loaded policy is an explicit deny-all state.
    pub fn authorizes_namespace(&self, target: &ObjectNamespace) -> bool {
        let node_id = self.node_id.as_deref().unwrap_or(&self.listen);
        self.namespace_policy
            .as_ref()
            .is_some_and(|policy| policy.authorizes(node_id, target))
    }

    /// Fail fast on invalid configuration with an actionable message.
    pub fn validate(&self) -> Result<()> {
        validate_namespace_config_count(self.namespaces.len())?;
        self.resolved_backend()?;
        if let Some(endpoint) = &self.credential_endpoint {
            self.resolved_broker()?;
            crate::request::validate_broker_url(endpoint.expose()).map_err(|_| {
                Error::Other(
                    "[broker].broker_endpoint (credential_endpoint) must be a full HTTP(S) URL \
                     without userinfo or fragment"
                        .into(),
                )
            })?;
        } else {
            self.resolved_buckets()?;
        }
        if self.credential_broker_timeout_ms == Some(0) {
            return Err(Error::Other(
                "credential_broker_timeout_ms must be positive".into(),
            ));
        }
        if self.listen.is_empty() {
            return Err(Error::Other("listen address must not be empty".into()));
        }
        if self.admin_listen.is_empty() {
            return Err(Error::Other(
                "admin_listen address must not be empty".into(),
            ));
        }
        if self.coordinator.is_empty() {
            return Err(Error::Other("coordinator address must not be empty".into()));
        }
        if self.control_listen.is_some() != self.control_tls.is_some() {
            return Err(Error::Other(
                "control_listen and [control_tls] must be configured together".into(),
            ));
        }
        if self.control_listen.as_ref().is_some_and(String::is_empty) {
            return Err(Error::Other(
                "control_listen address must not be empty when set".into(),
            ));
        }
        if self.cluster_id.is_empty() {
            return Err(Error::Other("cluster_id must not be empty".into()));
        }
        crate::namespace_rules::validate(&self.namespace_rules)?;
        for rule in &self.namespace_rules {
            if let Some(limits) = rule.config.rate_limits {
                limits
                    .validate()
                    .map_err(|e| Error::Other(format!("invalid namespace rule limits: {e}")))?;
            }
            if let Some(hours) = rule.config.page_tti_hours {
                self.validate_namespace_tti(&NamespaceCacheConfig::default(), hours)?;
            }
        }
        for name in self.namespaces.keys() {
            crate::NamespaceId::named(name)
                .validate()
                .map_err(|e| Error::Other(e.to_string()))?;
            self.validate_namespace_cache(&self.namespace_overrides(name))?;
        }
        validate_worker_rate_limits(&self.rate_limits)?;
        if self.node_id.as_ref().is_some_and(String::is_empty) {
            return Err(Error::Other("node_id must not be empty when set".into()));
        }
        // The advertised address is handed to clients to dial, so it must be a
        // concrete routable address, never a wildcard bind (issue #118).
        if self.advertise_addr.is_empty() {
            return Err(Error::Other("advertise_addr must not be empty".into()));
        }
        // The advertised address is handed to clients to dial, so a wildcard
        // bind is unreachable. When it parses as an IP socket address, reject an
        // unspecified IP so every spelling of the wildcard is caught (`0.0.0.0`,
        // `::`, `[::]`, `[::0]`, `0:0:0:0:0:0:0:0`, ...), not just two string
        // prefixes (issue #118, hardened per #167). A non-IP form (hostname:port)
        // does not parse as SocketAddr and is left to DNS — it is never a
        // wildcard, so it is permitted as before.
        if let Ok(addr) = self.advertise_addr.parse::<std::net::SocketAddr>() {
            if addr.ip().is_unspecified() {
                return Err(Error::Other(format!(
                    "advertise_addr {:?} is a wildcard bind and is unreachable by clients; \
                     set advertise_addr (or TALON_WORKER_ADVERTISE_ADDR) to a routable address",
                    self.advertise_addr
                )));
            }
        }
        if self.heartbeat_interval_ms == 0 {
            return Err(Error::Other(
                "heartbeat_interval_ms must be greater than zero".into(),
            ));
        }
        for (name, value) in [
            ("listen", self.listen.as_str()),
            ("admin_listen", self.admin_listen.as_str()),
            ("cluster_id", self.cluster_id.as_str()),
        ] {
            if value.len() > MAX_STATUS_FIELD_BYTES {
                return Err(Error::Other(format!(
                    "{name} is {} bytes; maximum is {MAX_STATUS_FIELD_BYTES}",
                    value.len()
                )));
            }
        }
        if let Some(node_id) = &self.node_id {
            if node_id.len() > MAX_STATUS_FIELD_BYTES {
                return Err(Error::Other(format!(
                    "node_id is {} bytes; maximum is {MAX_STATUS_FIELD_BYTES}",
                    node_id.len()
                )));
            }
        }
        if let Some(control_tls) = &self.control_tls {
            control_tls.validate()?;
        }
        if self.block_size == 0 {
            return Err(Error::Other("block_size must be > 0".into()));
        }
        if self.stale_gc_head_concurrency == 0 || self.stale_gc_head_concurrency > 1024 {
            return Err(Error::Other(
                "stale_gc_head_concurrency must be in 1..=1024".into(),
            ));
        }
        if self.ownership_gc_replicas == 0 {
            return Err(Error::Other(
                "ownership GC replica count must be positive".into(),
            ));
        }
        for (name, value) in [
            (
                "data_plane_connections_per_thread",
                self.data_plane_connections_per_thread,
            ),
            (
                "background_task_concurrency",
                self.background_task_concurrency,
            ),
            ("background_io_concurrency", self.background_io_concurrency),
            (
                "background_scan_batch_size",
                self.background_scan_batch_size,
            ),
            (
                "background_delete_batch_size",
                self.background_delete_batch_size,
            ),
        ] {
            validate_batch_size(name, value)?;
        }
        if background_io_bytes_per_sec(self.background_io_max_mb_per_sec).is_none() {
            return Err(Error::Other(
                "background_io_max_mb_per_sec overflows bytes/s".into(),
            ));
        }
        validate_eviction_watermarks(
            self.async_eviction_low_watermark,
            self.async_eviction_high_watermark,
        )?;
        for (name, value, unit) in [
            (
                "file_cleanup_interval_hours",
                self.file_cleanup_interval_hours,
                3_600_000,
            ),
            (
                "async_eviction_check_interval_minutes",
                self.async_eviction_check_interval_minutes,
                60_000,
            ),
        ] {
            validate_positive_duration(name, value, unit)?;
        }
        for (name, size) in [
            ("page_gc_scan_batch_size", self.page_gc_scan_batch_size),
            ("page_gc_delete_batch_size", self.page_gc_delete_batch_size),
        ] {
            validate_batch_size(name, size)?;
        }
        if self.page_gc_io_concurrency > (usize::MAX >> 3) {
            return Err(Error::Other(
                "page_gc_io_concurrency exceeds semaphore capacity".into(),
            ));
        }
        if self.page_gc_io_concurrency == 0 {
            return Err(Error::Other("page_gc_io_concurrency must be > 0".into()));
        }
        if self.cache_dirs.is_empty() {
            return Err(Error::Other("at least one cache_dir is required".into()));
        }
        if self.small_object_threshold_bytes > 0
            && (self.small_object_threshold_bytes > 128 << 20
                || self.small_object_segment_bytes
                    < self.small_object_threshold_bytes.saturating_add(65536 + 64)
                || self.small_object_segment_bytes > 1 << 30
                || self.small_object_segment_bytes.saturating_mul(4) > self.capacity_bytes)
        {
            return Err(Error::Other("small object segment must fit threshold + key, be <= 1 GiB, and capacity must fit four segments".into()));
        }
        if self.capacity_bytes < self.block_size as u64 {
            return Err(Error::Other(format!(
                "capacity_bytes ({}) must be >= block_size ({})",
                self.capacity_bytes, self.block_size
            )));
        }
        self.validate_namespace_cache(&NamespaceCacheConfig::default())
    }

    fn validate_namespace_cache(&self, overrides: &NamespaceCacheConfig) -> Result<()> {
        let l1 = overrides
            .l1_page_size_bytes
            .unwrap_or(self.l1_page_size_bytes);
        let paged = overrides
            .l2_page_size_bytes
            .unwrap_or(self.l2_page_size_bytes);
        let miss_concurrency = overrides
            .paged_miss_run_concurrency
            .unwrap_or(self.paged_miss_run_concurrency);
        validate_positive_duration(
            "page_access_checkpoint_interval_minutes",
            overrides
                .page_access_checkpoint_interval_minutes
                .unwrap_or(self.page_access_checkpoint_interval_minutes),
            60_000,
        )?;
        validate_positive_duration(
            "page_gc_interval_minutes",
            overrides
                .page_gc_interval_minutes
                .unwrap_or(self.page_gc_interval_minutes),
            60_000,
        )?;
        self.validate_namespace_tti(
            overrides,
            overrides.page_tti_hours.unwrap_or(self.page_tti_hours),
        )?;
        let minimum_load = if paged == 0 {
            u64::from(self.block_size)
        } else {
            paged
        };
        let minimum_load = minimum_load.max(
            self.small_object_threshold_bytes
                .min(u64::from(self.block_size)),
        );
        if self.load_inflight_bytes == 0
            || self.load_inflight_bytes < minimum_load
            || self.load_inflight_bytes > (usize::MAX >> 3) as u64
        {
            return Err(Error::Other(
                "load_inflight_bytes must fit one L2 page (paged) or block (whole) and not exceed semaphore capacity".into(),
            ));
        }
        if miss_concurrency == 0 {
            return Err(Error::Other(
                "paged_miss_run_concurrency must be > 0".into(),
            ));
        }
        if self.l1_capacity_bytes > 0 {
            if l1 == 0 {
                return Err(Error::Other(
                    "l1_page_size_bytes must be > 0 when L1 is enabled".into(),
                ));
            }
            if l1 > self.l1_capacity_bytes {
                return Err(Error::Other(format!(
                    "l1_page_size_bytes ({}) must be <= l1_capacity_bytes ({})",
                    l1, self.l1_capacity_bytes
                )));
            }
            if l1 > self.block_size as u64 {
                return Err(Error::Other(format!(
                    "l1_page_size_bytes ({}) must be <= block_size ({})",
                    l1, self.block_size
                )));
            }
            if u64::from(self.block_size) % l1 != 0 {
                return Err(Error::Other(format!(
                    "block_size ({}) must be divisible by l1_page_size_bytes ({})",
                    self.block_size, l1
                )));
            }
        }
        if paged > 0 {
            if paged > self.block_size as u64 {
                return Err(Error::Other(format!(
                    "l2_page_size_bytes ({}) must be <= block_size ({})",
                    paged, self.block_size
                )));
            }
            if u64::from(self.block_size) % paged != 0 {
                return Err(Error::Other(format!(
                    "block_size ({}) must be divisible by l2_page_size_bytes ({})",
                    self.block_size, paged
                )));
            }
            // L1 sits above L2 and is filled one L2 page at a time. Differing
            // page sizes would make an L1 admission span several L2 pages, so a
            // single-page L2 hit could never fill an L1 entry.
            if self.l1_capacity_bytes > 0 && l1 != paged {
                return Err(Error::Other(format!(
                    "l1_page_size_bytes ({}) must equal l2_page_size_bytes ({}) when both \
                     tiers are enabled",
                    l1, paged
                )));
            }
        }
        Ok(())
    }
}

pub(crate) fn validate_worker_rate_limits(policy: &RateLimitPolicy) -> Result<()> {
    if policy.overrides.len() > 4096 {
        return Err(Error::Other("too many namespace overrides".into()));
    }
    for name in policy.overrides.keys() {
        crate::NamespaceContext::new(name).map_err(|e| Error::Other(e.to_string()))?;
    }
    policy
        .validate()
        .map_err(|e| Error::Other(format!("invalid [rate_limits]: {e}")))
}

pub(crate) fn validate_namespace_config_count(count: usize) -> Result<()> {
    const MAX_NAMESPACE_CONFIGS: usize = 4096;
    if count > MAX_NAMESPACE_CONFIGS {
        return Err(Error::Other(format!(
            "too many namespace configurations (maximum {MAX_NAMESPACE_CONFIGS})"
        )));
    }
    Ok(())
}

pub(crate) fn validate_batch_size(name: &str, size: usize) -> Result<()> {
    if size == 0 || size > (usize::MAX >> 3) {
        return Err(Error::Other(format!("invalid {name}")));
    }
    Ok(())
}

pub(crate) fn validate_eviction_watermarks(low: f64, high: f64) -> Result<()> {
    if !(0.0 < low && low < high && high < 1.0) {
        return Err(Error::Other(
            "async eviction watermarks must satisfy 0 < low < high < 1".into(),
        ));
    }
    Ok(())
}

fn checked_duration_ms(name: &str, value: u64, unit: u64) -> Result<u64> {
    let millis = value
        .checked_mul(unit)
        .ok_or_else(|| Error::Other(format!("{name} overflows milliseconds")))?;
    if std::time::Instant::now()
        .checked_add(std::time::Duration::from_millis(millis))
        .is_none()
    {
        return Err(Error::Other(format!("{name} overflows monotonic clock")));
    }
    Ok(millis)
}

fn validate_positive_duration(name: &str, value: u64, unit: u64) -> Result<()> {
    if value == 0 {
        return Err(Error::Other(format!("{name} must be > 0")));
    }
    checked_duration_ms(name, value, unit).map(|_| ())
}

pub(crate) fn checked_tti_ms(hours: u64) -> Result<u64> {
    checked_duration_ms("page_tti_hours", hours, 3_600_000)
}

/// Check idle expiration against the storage layout and checkpoint schedule.
pub fn validate_page_tti(tti_ms: u64, supported: bool, checkpoint_ms: u64) -> Result<()> {
    if tti_ms > 0 {
        if !supported {
            return Err(Error::Other(
                "page_tti_hours requires paged L2 or small-object storage".into(),
            ));
        }
        if checkpoint_ms > tti_ms {
            return Err(Error::Other(
                "page_access_checkpoint_interval_minutes must not exceed page_tti_hours".into(),
            ));
        }
    }
    Ok(())
}

/// The Kubernetes Downward API can expose a Pod IP but cannot append a port.
/// Accept that common shape and inherit the configured data-plane listen port.
fn normalize_worker_advertise_addr(advertise_addr: String, listen: &str) -> String {
    let Ok(ip) = advertise_addr.parse::<std::net::IpAddr>() else {
        return advertise_addr;
    };
    let Ok(listen) = listen.parse::<std::net::SocketAddr>() else {
        return advertise_addr;
    };
    std::net::SocketAddr::new(ip, listen.port()).to_string()
}

/// Fully-resolved FUSE client configuration.
///
/// Mirrors the layered pattern of [`WorkerConfig`]: a resolved struct plus an
/// optional-field [`FuseConfigPatch`] folded across defaults < file < env < CLI.
/// The FUSE client is read-only; these knobs tune where it mounts, which
/// coordinator it asks for placement, and its client-side caching / readahead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuseConfig {
    /// Directory to mount the Talon filesystem at.
    pub mountpoint: PathBuf,
    /// Address of the coordinator to resolve placement + membership against.
    pub coordinator: String,
    /// Mount-relative backend namespace to enumerate at startup.
    ///
    /// Must name at least a backend and bucket/container, for example
    /// `s3/my-bucket` or `az/my-container/datasets`.
    pub namespace_prefix: String,
    /// Logical block size in bytes (must match the cluster's; 256 MiB default).
    pub block_size: u32,
    /// Placement-cache entry TTL in milliseconds.
    ///
    /// A cached block→owners mapping is treated as a miss once older than this,
    /// bounding how long a client can act on stale placement before refreshing.
    pub placement_ttl_ms: u64,
    /// Number of blocks to prefetch ahead once a sequential read run is detected.
    ///
    /// `0` disables readahead entirely.
    pub readahead_blocks: u32,
}

mod fuse_defaults {
    pub const MOUNTPOINT: &str = "/mnt/talon";
    pub const COORDINATOR: &str = "127.0.0.1:7000";

    scalar_defaults! {
        BLOCK_SIZE: u32 = 268435456,
        PLACEMENT_TTL_MS: u64 = 5000,
        READAHEAD_BLOCKS: u32 = 4,
    }
}

impl Default for FuseConfig {
    fn default() -> Self {
        Self {
            mountpoint: PathBuf::from(fuse_defaults::MOUNTPOINT),
            coordinator: fuse_defaults::COORDINATOR.into(),
            namespace_prefix: String::new(),
            block_size: fuse_defaults::BLOCK_SIZE,
            placement_ttl_ms: fuse_defaults::PLACEMENT_TTL_MS,
            readahead_blocks: fuse_defaults::READAHEAD_BLOCKS,
        }
    }
}

/// An optional-field overlay for [`FuseConfig`].
///
/// Deserialized from the config file, and also assembled from env and CLI
/// layers. Every field is optional so a layer only overrides what it sets.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuseConfigPatch {
    /// Override for [`FuseConfig::mountpoint`].
    pub mountpoint: Option<PathBuf>,
    /// Override for [`FuseConfig::coordinator`].
    pub coordinator: Option<String>,
    /// Override for [`FuseConfig::namespace_prefix`].
    pub namespace_prefix: Option<String>,
    /// Override for [`FuseConfig::block_size`].
    pub block_size: Option<u32>,
    /// Override for [`FuseConfig::placement_ttl_ms`].
    pub placement_ttl_ms: Option<u64>,
    /// Override for [`FuseConfig::readahead_blocks`].
    pub readahead_blocks: Option<u32>,
}

impl Patch for FuseConfigPatch {
    fn merge(self, base: Self) -> Self {
        Self {
            mountpoint: self.mountpoint.or(base.mountpoint),
            coordinator: self.coordinator.or(base.coordinator),
            namespace_prefix: self.namespace_prefix.or(base.namespace_prefix),
            block_size: self.block_size.or(base.block_size),
            placement_ttl_ms: self.placement_ttl_ms.or(base.placement_ttl_ms),
            readahead_blocks: self.readahead_blocks.or(base.readahead_blocks),
        }
    }
}

/// Single source of truth for the FUSE client's `TALON_FUSE_*` environment
/// variables, shared by the parser and the documentation generator.
pub const FUSE_ENV_SCHEMA: &[ConfigVar] = &[
    ConfigVar {
        env: "TALON_FUSE_MOUNTPOINT",
        key: "mountpoint",
        default: Some(fuse_defaults::MOUNTPOINT),
        cli: true,
        secret: false,
        help: "Directory to mount the Talon filesystem at.",
    },
    ConfigVar {
        env: "TALON_FUSE_COORDINATOR",
        key: "coordinator",
        default: Some(fuse_defaults::COORDINATOR),
        cli: true,
        secret: false,
        help: "Coordinator address for placement and membership.",
    },
    ConfigVar {
        env: "TALON_FUSE_NAMESPACE_PREFIX",
        key: "namespace_prefix",
        default: None,
        cli: true,
        secret: false,
        help: "Backend namespace to enumerate (for example, `az/container`).",
    },
    ConfigVar {
        env: "TALON_FUSE_BLOCK_SIZE",
        key: "block_size",
        default: Some(fuse_defaults::text::BLOCK_SIZE),
        cli: true,
        secret: false,
        help: "Logical block size (bytes); must match the cluster.",
    },
    ConfigVar {
        env: "TALON_FUSE_PLACEMENT_TTL_MS",
        key: "placement_ttl_ms",
        default: Some(fuse_defaults::text::PLACEMENT_TTL_MS),
        cli: false,
        secret: false,
        help: "Placement-cache entry TTL (ms).",
    },
    ConfigVar {
        env: "TALON_FUSE_READAHEAD_BLOCKS",
        key: "readahead_blocks",
        default: Some(fuse_defaults::text::READAHEAD_BLOCKS),
        cli: false,
        secret: false,
        help: "Client-side readahead depth in blocks.",
    },
];

pub(crate) mod fuse_env {
    pub const MOUNTPOINT: &str = "TALON_FUSE_MOUNTPOINT";
    pub const COORDINATOR: &str = "TALON_FUSE_COORDINATOR";
    pub const NAMESPACE_PREFIX: &str = "TALON_FUSE_NAMESPACE_PREFIX";
    pub const BLOCK_SIZE: &str = "TALON_FUSE_BLOCK_SIZE";
    pub const PLACEMENT_TTL_MS: &str = "TALON_FUSE_PLACEMENT_TTL_MS";
    pub const READAHEAD_BLOCKS: &str = "TALON_FUSE_READAHEAD_BLOCKS";
}

impl FuseConfigPatch {
    /// Parse a patch from a TOML config-file string.
    pub fn from_toml(s: &str) -> Result<Self> {
        toml::from_str(s).map_err(|e| Error::Other(format!("invalid config file: {e}")))
    }

    /// Read a patch from a TOML file path. A missing file yields an empty patch.
    pub fn from_file(path: &std::path::Path) -> Result<Self> {
        match std::fs::read_to_string(path) {
            Ok(s) => Self::from_toml(&s),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e.into()),
        }
    }

    /// Assemble a patch from `TALON_FUSE_*` environment variables.
    ///
    /// Recognized keys: `TALON_FUSE_MOUNTPOINT`, `TALON_FUSE_COORDINATOR`,
    /// `TALON_FUSE_NAMESPACE_PREFIX`, `TALON_FUSE_BLOCK_SIZE`,
    /// `TALON_FUSE_PLACEMENT_TTL_MS`, `TALON_FUSE_READAHEAD_BLOCKS`.
    pub fn from_env() -> Result<Self> {
        Self::from_env_with(|k| std::env::var(k).ok())
    }

    /// Like [`from_env`](Self::from_env) but with an injectable lookup, for tests.
    pub fn from_env_with(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let parse_u32 = |v: String, k: &str| {
            v.parse::<u32>()
                .map_err(|_| Error::Other(format!("{k}: invalid u32: {v:?}")))
        };
        let parse_u64 = |v: String, k: &str| {
            v.parse::<u64>()
                .map_err(|_| Error::Other(format!("{k}: invalid u64: {v:?}")))
        };
        Ok(Self {
            mountpoint: get(fuse_env::MOUNTPOINT).map(PathBuf::from),
            coordinator: get(fuse_env::COORDINATOR),
            namespace_prefix: get(fuse_env::NAMESPACE_PREFIX),
            block_size: get(fuse_env::BLOCK_SIZE)
                .map(|v| parse_u32(v, fuse_env::BLOCK_SIZE))
                .transpose()?,
            placement_ttl_ms: get(fuse_env::PLACEMENT_TTL_MS)
                .map(|v| parse_u64(v, fuse_env::PLACEMENT_TTL_MS))
                .transpose()?,
            readahead_blocks: get(fuse_env::READAHEAD_BLOCKS)
                .map(|v| parse_u32(v, fuse_env::READAHEAD_BLOCKS))
                .transpose()?,
        })
    }
}

impl FuseConfig {
    /// Resolve config across all layers: defaults < file < env < CLI.
    pub fn resolve(
        file: FuseConfigPatch,
        env: FuseConfigPatch,
        cli: FuseConfigPatch,
    ) -> Result<Self> {
        let merged = cli.merge(env).merge(file);
        let d = FuseConfig::default();
        let cfg = FuseConfig {
            mountpoint: merged.mountpoint.unwrap_or(d.mountpoint),
            coordinator: merged.coordinator.unwrap_or(d.coordinator),
            namespace_prefix: merged.namespace_prefix.unwrap_or(d.namespace_prefix),
            block_size: merged.block_size.unwrap_or(d.block_size),
            placement_ttl_ms: merged.placement_ttl_ms.unwrap_or(d.placement_ttl_ms),
            readahead_blocks: merged.readahead_blocks.unwrap_or(d.readahead_blocks),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Fail fast on invalid configuration with an actionable message.
    pub fn validate(&self) -> Result<()> {
        if self.mountpoint.as_os_str().is_empty() {
            return Err(Error::Other("mountpoint must not be empty".into()));
        }
        if self.coordinator.is_empty() {
            return Err(Error::Other("coordinator address must not be empty".into()));
        }
        // Accept the historical absolute-looking spelling (`/s3/bucket`), but
        // otherwise require a canonical namespace path. Empty, `.` and `..`
        // components are ambiguous once the prefix is mapped into the FUSE
        // tree and can cause the mounted path to address a different object.
        // One trailing slash is meaningful after a non-empty key prefix (for
        // example, `s3/bucket/dir/` must not also match `dir2`) and is retained.
        let trimmed = self
            .namespace_prefix
            .strip_prefix('/')
            .unwrap_or(&self.namespace_prefix);
        if trimmed.starts_with('/') {
            return Err(Error::Other(format!(
                "namespace_prefix must not contain multiple leading slashes: {:?}",
                self.namespace_prefix
            )));
        }
        let parts: Vec<&str> = trimmed.split('/').collect();
        let backend = parts.first().copied().unwrap_or_default();
        if !matches!(
            backend.parse::<crate::Backend>(),
            Ok(parsed) if parsed.prefix() == backend
        ) {
            return Err(Error::Other(format!(
                "namespace_prefix must start with a supported backend (s3, gcs, or az): {:?}",
                self.namespace_prefix
            )));
        }
        let bucket = parts.get(1).copied().unwrap_or_default();
        if matches!(bucket, "" | "." | "..") {
            return Err(Error::Other(format!(
                "namespace_prefix must name a bucket/container (for example, az/container): {:?}",
                self.namespace_prefix
            )));
        }
        const MAX_FUSE_COMPONENT_BYTES: usize = 255;
        let invalid_component = parts.iter().enumerate().any(|(index, component)| {
            let is_key_trailing_slash =
                index + 1 == parts.len() && index >= 3 && component.is_empty();
            matches!(*component, "." | "..")
                || (component.is_empty() && !is_key_trailing_slash)
                || component.as_bytes().contains(&0)
                || component.len() > MAX_FUSE_COMPONENT_BYTES
        });
        if invalid_component {
            return Err(Error::Other(format!(
                "namespace_prefix contains an empty, `.` or `..` component, a NUL byte, or a component longer than {MAX_FUSE_COMPONENT_BYTES} bytes: {:?}",
                self.namespace_prefix
            )));
        }
        if self.block_size == 0 {
            return Err(Error::Other("block_size must be > 0".into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ownership_gc_configuration_precedence_and_validation() {
        let file = WorkerConfigPatch::from_toml(
            "ownership_gc_enabled = false\nownership_gc_replicas = 2\n",
        )
        .unwrap();
        let env = WorkerConfigPatch::from_env_with(|name| match name {
            "TALON_WORKER_OWNERSHIP_GC_ENABLED" => Some("true".into()),
            "TALON_WORKER_OWNERSHIP_GC_REPLICAS" => Some("3".into()),
            _ => None,
        })
        .unwrap();
        let cfg = WorkerConfig::resolve(file, env, Default::default()).unwrap();
        assert!(cfg.ownership_gc_enabled);
        assert_eq!(cfg.ownership_gc_replicas, 3);
        assert!(WorkerConfig::default().ownership_gc_enabled);
        assert!(
            WorkerConfig::resolve(Default::default(), Default::default(), Default::default())
                .unwrap()
                .ownership_gc_enabled
        );
        let disabled = WorkerConfigPatch::from_toml("ownership_gc_enabled = false").unwrap();
        assert!(
            !WorkerConfig::resolve(disabled, Default::default(), Default::default())
                .unwrap()
                .ownership_gc_enabled
        );
        let env_disabled = WorkerConfigPatch::from_env_with(|name| match name {
            "TALON_WORKER_OWNERSHIP_GC_ENABLED" => Some("false".into()),
            _ => None,
        })
        .unwrap();
        let enabled = WorkerConfigPatch::from_toml("ownership_gc_enabled = true").unwrap();
        assert!(
            !WorkerConfig::resolve(enabled, env_disabled, Default::default())
                .unwrap()
                .ownership_gc_enabled
        );
        let patch = WorkerConfigPatch::from_toml("ownership_gc_replicas = 0").unwrap();
        assert!(WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err());
    }

    #[test]
    fn reset_incompatible_cache_defaults_on_and_respects_precedence() {
        assert!(WorkerConfig::default().reset_incompatible_cache);
        assert!(
            WorkerConfig::resolve(Default::default(), Default::default(), Default::default())
                .unwrap()
                .reset_incompatible_cache
        );
        let file = WorkerConfigPatch::from_toml("reset_incompatible_cache = false").unwrap();
        assert!(
            !WorkerConfig::resolve(file.clone(), Default::default(), Default::default())
                .unwrap()
                .reset_incompatible_cache
        );
        let env = WorkerConfigPatch::from_env_with(|key| {
            (key == worker_env::RESET_INCOMPATIBLE_CACHE).then(|| "true".to_owned())
        })
        .unwrap();
        assert!(
            WorkerConfig::resolve(file.clone(), env.clone(), Default::default())
                .unwrap()
                .reset_incompatible_cache
        );
        let cli = WorkerConfigPatch {
            reset_incompatible_cache: Some(false),
            ..Default::default()
        };
        assert!(
            !WorkerConfig::resolve(file, env, cli)
                .unwrap()
                .reset_incompatible_cache
        );
        assert!(WorkerConfigPatch::from_env_with(|key| {
            (key == worker_env::RESET_INCOMPATIBLE_CACHE).then(|| "invalid".to_owned())
        })
        .is_err());
    }

    #[test]
    fn worker_environment_schema_covers_every_patch_lookup() {
        use std::{cell::RefCell, collections::BTreeSet};
        let parsed = RefCell::new(BTreeSet::new());
        WorkerConfigPatch::from_env_with(|name| {
            parsed.borrow_mut().insert(name.to_owned());
            None
        })
        .unwrap();
        let documented: BTreeSet<_> = WORKER_ENV_SCHEMA
            .iter()
            .filter(|setting| setting.key != "(env only)")
            .map(|setting| setting.env.to_owned())
            .collect();
        assert_eq!(parsed.into_inner(), documented);
    }

    #[test]
    fn env_schemas_are_wellformed() {
        // Each schema's env names are unique and use its component prefix,
        // except for shared origin credential and Broker settings.
        for (label, schema, prefix) in [
            ("worker", WORKER_ENV_SCHEMA, "TALON_WORKER_"),
            ("fuse", FUSE_ENV_SCHEMA, "TALON_FUSE_"),
        ] {
            let mut seen = std::collections::HashSet::new();
            for v in schema {
                assert!(
                    v.env.starts_with(prefix)
                        || (label == "worker"
                            && [
                                worker_env::ORIGIN_CREDENTIALS_SOURCE,
                                worker_env::CREDENTIAL_BROKER_URL,
                                worker_env::CREDENTIAL_BROKER_REQUEST,
                                worker_env::CREDENTIAL_BROKER_TIMEOUT_MS,
                            ]
                            .contains(&v.env)),
                    "{label}: {} lacks prefix {prefix} and is not an allowed global setting",
                    v.env
                );
                assert!(seen.insert(v.env), "{label}: duplicate env {}", v.env);
                assert!(!v.help.is_empty(), "{label}: {} has empty help", v.env);
            }
        }
        // The parser reads exactly the worker/fuse names declared in the
        // schema; spot-check the constants used by the parser are present.
        for name in [
            worker_env::LISTEN,
            worker_env::AZURE_ACCOUNT,
            worker_env::AZURE_SAS,
            worker_env::CREDENTIAL_BROKER_TIMEOUT_MS,
        ] {
            assert!(
                WORKER_ENV_SCHEMA.iter().any(|v| v.env == name),
                "worker schema missing {name}"
            );
        }
        for name in [
            fuse_env::MOUNTPOINT,
            fuse_env::NAMESPACE_PREFIX,
            fuse_env::READAHEAD_BLOCKS,
        ] {
            assert!(
                FUSE_ENV_SCHEMA.iter().any(|v| v.env == name),
                "fuse schema missing {name}"
            );
        }
    }

    #[test]
    fn worker_control_listener_and_tls_are_all_or_none() {
        let listener = WorkerConfigPatch {
            control_listen: Some("127.0.0.1:7002".into()),
            ..Default::default()
        };
        assert!(WorkerConfig::resolve(Default::default(), Default::default(), listener).is_err());

        let secure = WorkerConfigPatch {
            control_listen: Some("127.0.0.1:7002".into()),
            control_tls: Some(ControlTlsConfigPatch {
                ca_cert_path: Some("/tls/ca.pem".into()),
                cert_path: Some("/tls/worker.pem".into()),
                key_path: Some("/tls/worker-key.pem".into()),
                trust_domain: Some("cluster.example".into()),
            }),
            ..Default::default()
        };
        let config = WorkerConfig::resolve(Default::default(), Default::default(), secure).unwrap();
        assert_eq!(config.control_listen.as_deref(), Some("127.0.0.1:7002"));
        assert!(config.control_tls.is_some());
    }

    #[test]
    fn worker_namespace_authorization_uses_its_stable_node_id() {
        let mut config = WorkerConfig::default();
        let target = "s3/data/models/v1".parse().unwrap();
        assert!(!config.authorizes_namespace(&target));

        config.node_id = Some("worker-a".into());
        config.namespace_policy = Some(
            ObjectNamespacePolicy::from_toml(
                "version = 1\n\
                 [[workers]]\n\
                 node_id = \"worker-a\"\n\
                 grants = [\"s3/data/models\"]\n",
            )
            .unwrap(),
        );
        assert!(config.authorizes_namespace(&target));
        assert!(!config.authorizes_namespace(&"s3/data/private".parse().unwrap()));
    }

    #[test]
    fn worker_namespace_policy_path_parses_from_file_and_environment_layers() {
        let file = WorkerConfigPatch::from_toml("namespace_policy_path = \"/policy/file.toml\"\n")
            .unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_NAMESPACE_POLICY_PATH").then(|| "/policy/env.toml".to_string())
        })
        .unwrap();
        let merged = env.merge(file);
        assert_eq!(
            merged.namespace_policy_path.as_deref(),
            Some(std::path::Path::new("/policy/env.toml"))
        );
    }

    #[test]
    fn small_object_config_layers_and_geometry() {
        let defaults =
            WorkerConfig::resolve(Default::default(), Default::default(), Default::default())
                .unwrap();
        assert_eq!(defaults.small_object_threshold_bytes, 1 << 20);
        let disabled = WorkerConfig::resolve(
            WorkerConfigPatch::from_toml("small_object_threshold_bytes = 0").unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        assert_eq!(disabled.small_object_threshold_bytes, 0);
        let file = WorkerConfigPatch::from_toml(
            "small_object_threshold_bytes = 131072\nsmall_object_segment_bytes = 4194304",
        )
        .unwrap();
        let enabled =
            WorkerConfig::resolve(file.clone(), Default::default(), Default::default()).unwrap();
        assert_eq!(enabled.small_object_threshold_bytes, 131072);
        assert_eq!(enabled.small_object_segment_bytes, 4194304);
        let env = WorkerConfigPatch::from_env_with(|key| match key {
            worker_env::SMALL_OBJECT_THRESHOLD_BYTES => Some("0".into()),
            worker_env::SMALL_OBJECT_SEGMENT_BYTES => Some("8388608".into()),
            _ => None,
        })
        .unwrap();
        let disabled = WorkerConfig::resolve(file, env, Default::default()).unwrap();
        assert_eq!(disabled.small_object_threshold_bytes, 0);
        assert_eq!(disabled.small_object_segment_bytes, 8388608);
        for patch in [
            WorkerConfigPatch {
                block_size: Some(1 << 20),
                capacity_bytes: Some(128 << 20),
                ..Default::default()
            },
            WorkerConfigPatch {
                small_object_threshold_bytes: Some(131072),
                small_object_segment_bytes: Some(131072),
                ..Default::default()
            },
            WorkerConfigPatch {
                small_object_threshold_bytes: Some(131072),
                small_object_segment_bytes: Some(2 << 30),
                ..Default::default()
            },
            WorkerConfigPatch {
                small_object_threshold_bytes: Some(1 << 20),
                l2_page_size_bytes: Some(4096),
                load_inflight_bytes: Some(4096),
                ..Default::default()
            },
        ] {
            assert!(WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err());
        }
    }

    #[test]
    fn fd_cache_capacity_defaults_and_layers() {
        let defaults =
            WorkerConfig::resolve(Default::default(), Default::default(), Default::default())
                .unwrap();
        assert_eq!(defaults.whole_fd_cache_capacity, 1024);
        assert_eq!(defaults.page_fd_cache_capacity, 16384);
        let file = WorkerConfigPatch::from_toml(
            "whole_fd_cache_capacity = 17\npage_fd_cache_capacity = 129",
        )
        .unwrap();
        let from_file =
            WorkerConfig::resolve(file.clone(), Default::default(), Default::default()).unwrap();
        assert_eq!(from_file.whole_fd_cache_capacity, 17);
        assert_eq!(from_file.page_fd_cache_capacity, 129);
        let env = WorkerConfigPatch::from_env_with(|key| match key {
            worker_env::WHOLE_FD_CACHE_CAPACITY => Some("0".into()),
            worker_env::PAGE_FD_CACHE_CAPACITY => Some("257".into()),
            _ => None,
        })
        .unwrap();
        let from_env =
            WorkerConfig::resolve(file.clone(), env.clone(), Default::default()).unwrap();
        assert_eq!(from_env.whole_fd_cache_capacity, 0);
        assert_eq!(from_env.page_fd_cache_capacity, 257);
        let override_patch = WorkerConfigPatch {
            page_fd_cache_capacity: Some(0),
            ..Default::default()
        };
        let overridden = WorkerConfig::resolve(file, env, override_patch).unwrap();
        assert_eq!(overridden.whole_fd_cache_capacity, 0);
        assert_eq!(overridden.page_fd_cache_capacity, 0);
    }

    #[test]
    fn fd_cache_capacity_rejects_invalid_values() {
        for key in [
            worker_env::WHOLE_FD_CACHE_CAPACITY,
            worker_env::PAGE_FD_CACHE_CAPACITY,
        ] {
            for value in ["-1", "abc", "18446744073709551616"] {
                assert!(
                    WorkerConfigPatch::from_env_with(|name| {
                        (name == key).then(|| value.to_owned())
                    })
                    .is_err(),
                    "{key}={value}"
                );
            }
        }
        for key in ["whole_fd_cache_capacity", "page_fd_cache_capacity"] {
            for value in ["-1", "1.5", "\"invalid\""] {
                assert!(WorkerConfigPatch::from_toml(&format!("{key} = {value}")).is_err());
            }
        }
    }

    #[test]
    fn load_byte_budget_defaults_layers_and_validation() {
        assert_eq!(WorkerConfig::default().load_inflight_bytes, 1 << 30);
        let file = WorkerConfigPatch::from_toml("load_inflight_bytes = 536870912").unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| {
            (key == worker_env::LOAD_INFLIGHT_BYTES).then(|| "2147483648".into())
        })
        .unwrap();
        assert_eq!(
            WorkerConfig::resolve(file.clone(), Default::default(), Default::default())
                .unwrap()
                .load_inflight_bytes,
            512 << 20
        );
        assert_eq!(
            WorkerConfig::resolve(file, env, Default::default())
                .unwrap()
                .load_inflight_bytes,
            2 << 30
        );
        for budget in [0, (256 << 20) - 1, u64::MAX] {
            let cfg = WorkerConfig {
                load_inflight_bytes: budget,
                ..Default::default()
            };
            assert!(cfg
                .validate()
                .unwrap_err()
                .to_string()
                .contains("load_inflight_bytes"));
        }
        let mut cfg = WorkerConfig {
            small_object_threshold_bytes: 0,
            l2_page_size_bytes: 64 << 10,
            load_inflight_bytes: 64 << 10,
            ..Default::default()
        };
        cfg.validate().unwrap();
        cfg.load_inflight_bytes -= 1;
        assert!(cfg
            .validate()
            .unwrap_err()
            .to_string()
            .contains("load_inflight_bytes"));
    }

    #[test]
    fn worker_schema_defaults_match_typed_worker_defaults() {
        let defaults = serde_json::to_value(WorkerConfig::default()).unwrap();
        for entry in WORKER_ENV_SCHEMA {
            if entry.key == "advertise_addr" {
                assert_eq!(entry.default, Some("<listen>"));
                continue;
            }
            let expected = match &defaults[entry.key] {
                serde_json::Value::String(value) => value.clone(),
                serde_json::Value::Array(paths) => paths
                    .iter()
                    .map(|path| path.as_str().unwrap())
                    .collect::<Vec<_>>()
                    .join(":"),
                serde_json::Value::Bool(value) => value.to_string(),
                serde_json::Value::Number(value) => value.to_string(),
                _ => continue,
            };
            assert_eq!(entry.default, Some(expected.as_str()), "{}", entry.key);
        }
        let default = |key| {
            WORKER_ENV_SCHEMA
                .iter()
                .find(|entry| entry.key == key)
                .unwrap()
                .default
        };
        assert_eq!(default("listen"), Some("127.0.0.1:7001"));
        assert_eq!(default("page_tti_hours"), Some("0"));
        assert_eq!(default("s3_region"), None);
        assert_eq!(
            default("broker.timeout_ms"),
            Some(crate::BROKER_REQUEST_TIMEOUT_MS.to_string().as_str())
        );
    }

    #[test]
    fn defaults_are_valid() {
        WorkerConfig::default().validate().unwrap();
    }

    #[test]
    fn connection_budget_layers_and_validation() {
        assert_eq!(
            WorkerConfig::default().data_plane_connections_per_thread,
            8192
        );
        let file =
            WorkerConfigPatch::from_toml("data_plane_connections_per_thread = 2048").unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_DATA_PLANE_CONNECTIONS_PER_THREAD").then(|| "4096".to_owned())
        })
        .unwrap();
        for (env, cli, expected) in [
            (
                WorkerConfigPatch::default(),
                WorkerConfigPatch::default(),
                2048,
            ),
            (env.clone(), WorkerConfigPatch::default(), 4096),
            (
                env,
                WorkerConfigPatch {
                    data_plane_connections_per_thread: Some(16384),
                    ..Default::default()
                },
                16384,
            ),
        ] {
            assert_eq!(
                WorkerConfig::resolve(file.clone(), env, cli)
                    .unwrap()
                    .data_plane_connections_per_thread,
                expected
            );
        }
        for value in [0, usize::MAX] {
            let config = WorkerConfig {
                data_plane_connections_per_thread: value,
                ..Default::default()
            };
            assert!(config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("data_plane_connections_per_thread"));
        }
        let error = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_DATA_PLANE_CONNECTIONS_PER_THREAD").then(|| "invalid".to_owned())
        })
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("TALON_WORKER_DATA_PLANE_CONNECTIONS_PER_THREAD"));
    }

    #[test]
    fn precedence_cli_over_env_over_file_over_default() {
        // block_size only in file; coordinator in file+env; listen in all three.
        let file = WorkerConfigPatch {
            listen: Some("file:1".into()),
            coordinator: Some("file-coord".into()),
            block_size: Some(1 << 20),
            ..Default::default()
        };
        let env = WorkerConfigPatch {
            listen: Some("env:1".into()),
            coordinator: Some("env-coord".into()),
            ..Default::default()
        };
        let cli = WorkerConfigPatch {
            listen: Some("cli:1".into()),
            ..Default::default()
        };

        let cfg = WorkerConfig::resolve(file, env, cli).unwrap();
        assert_eq!(cfg.listen, "cli:1"); // CLI wins
        assert_eq!(cfg.coordinator, "env-coord"); // env beats file
        assert_eq!(cfg.block_size, 1 << 20); // file beats default
        assert_eq!(cfg.capacity_bytes, WorkerConfig::default().capacity_bytes); // default
    }

    #[test]
    fn l1_config_respects_layer_precedence() {
        let file = WorkerConfigPatch {
            l1_capacity_bytes: Some(16 << 20),
            l1_page_size_bytes: Some(1 << 20),
            ..Default::default()
        };
        let env = WorkerConfigPatch {
            l1_capacity_bytes: Some(32 << 20),
            l1_page_size_bytes: Some(2 << 20),
            ..Default::default()
        };
        let cli = WorkerConfigPatch {
            l1_capacity_bytes: Some(64 << 20),
            ..Default::default()
        };

        let cfg = WorkerConfig::resolve(file, env, cli).unwrap();
        assert_eq!(cfg.l1_capacity_bytes, 64 << 20);
        assert_eq!(cfg.l1_page_size_bytes, 2 << 20);
    }

    #[test]
    fn from_toml_parses_and_rejects_unknown() {
        let patch = WorkerConfigPatch::from_toml(
            "listen = \"0.0.0.0:9000\"\ncache_dirs = [\"/a\", \"/b\"]\n\
             l1_capacity_bytes = 67108864\nl1_page_size_bytes = 1048576\n\
             paged_miss_run_concurrency = 4\n",
        )
        .unwrap();
        assert_eq!(patch.listen.as_deref(), Some("0.0.0.0:9000"));
        assert_eq!(patch.cache_dirs.unwrap().len(), 2);
        assert_eq!(patch.l1_capacity_bytes, Some(64 << 20));
        assert_eq!(patch.l1_page_size_bytes, Some(1 << 20));
        assert_eq!(patch.paged_miss_run_concurrency, Some(4));
        assert!(WorkerConfigPatch::from_toml("bogus_key = 1").is_err());
    }

    #[test]
    fn worker_backend_accepts_cloud_names() {
        for (selector, expected) in [
            (None, Backend::Azure),
            (Some("azure"), Backend::Azure),
            (Some("az"), Backend::Azure),
            (Some("blob"), Backend::Azure),
            (Some("s3"), Backend::S3),
            (Some("aws"), Backend::S3),
            (Some("ali"), Backend::Ali),
            (Some("oss"), Backend::Ali),
            (Some("tc"), Backend::Tc),
            (Some("cos"), Backend::Tc),
            (Some("gcs"), Backend::Gcs),
            (Some("gcp"), Backend::Gcs),
        ] {
            let cfg = WorkerConfig {
                backend: selector.map(str::to_owned),
                ..Default::default()
            };
            assert_eq!(cfg.resolved_backend().unwrap(), expected);
        }
    }

    #[test]
    fn bucket_toml_accepts_explicit_per_bucket_credentials() {
        let patch = WorkerConfigPatch::from_toml(
            r#"
backend = "tc"
s3_region = "ap-beijing"
s3_endpoint = "https://storage.example"
[[buckets]]
name = "static-bucket"
credentials_source = "aksk"
s3_access_key_id = "bucket-access"
s3_secret_access_key = "bucket-secret"
[[buckets]]
name = "iam-bucket"
credentials_source = "iam"
"#,
        )
        .unwrap();
        let cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
        let buckets = cfg.resolved_buckets().unwrap().unwrap();
        assert_eq!(buckets.len(), 2);
        assert_eq!(buckets[0].credentials_source, "aksk");
        assert_eq!(
            buckets[0].s3_access_key_id.as_deref(),
            Some("bucket-access")
        );
        assert_eq!(
            buckets[0].s3_secret_access_key.as_ref().unwrap().expose(),
            "bucket-secret"
        );
        assert_eq!(buckets[1].credentials_source, "iam");
        assert!(buckets[1].s3_access_key_id.is_none());
        assert!(buckets[1].s3_secret_access_key.is_none());
        assert!(buckets[1].s3_session_token.is_none());
        assert!(WorkerConfig::default()
            .resolved_buckets()
            .unwrap()
            .is_none());
    }

    #[test]
    fn bucket_connection_defaults_inherit_without_overwriting_local_values() {
        let cfg = WorkerConfig {
            backend: Some("s3".into()),
            s3_region: Some("us-east-1".into()),
            s3_endpoint: Some("http://default-s3:9000".into()),
            s3_path_style: Some(true),
            buckets: Some(vec![
                BucketConfig {
                    name: "inherited".into(),
                    credentials_source: "iam".into(),
                    ..Default::default()
                },
                BucketConfig {
                    name: "overridden".into(),
                    credentials_source: "iam".into(),
                    s3_region: Some("us-west-2".into()),
                    s3_endpoint: Some("http://local-s3:9001".into()),
                    s3_path_style: Some(false),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        };
        let buckets = cfg.resolved_buckets().unwrap().unwrap();
        assert_eq!(buckets[0].s3_region.as_deref(), Some("us-east-1"));
        assert_eq!(
            buckets[0].s3_endpoint.as_deref(),
            Some("http://default-s3:9000")
        );
        assert_eq!(buckets[0].s3_path_style, Some(true));
        assert_eq!(buckets[1].s3_region.as_deref(), Some("us-west-2"));
        assert_eq!(
            buckets[1].s3_endpoint.as_deref(),
            Some("http://local-s3:9001")
        );
        assert_eq!(buckets[1].s3_path_style, Some(false));
        assert!(cfg.buckets.as_ref().unwrap()[0].s3_region.is_none());

        for (backend, defaults, overrides, field, expected) in [
            (
                "gcs",
                "gcs_endpoint = 'http://default-gcs'",
                "",
                "gcs_endpoint",
                "http://default-gcs",
            ),
            (
                "azure",
                "azure_account = 'default-account'",
                "",
                "azure_account",
                "default-account",
            ),
            (
                "azure",
                "azure_account = 'default-account'\nazure_endpoint = 'http://default-azure'",
                "azure_account = 'local-account'",
                "azure_account",
                "local-account",
            ),
        ] {
            let patch = WorkerConfigPatch::from_toml(&format!(
                "backend = '{backend}'\n{defaults}\n[[buckets]]\nname = 'bucket'\ncredentials_source = 'iam'\n{overrides}"
            )).unwrap();
            let cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
            let bucket = cfg.resolved_buckets().unwrap().unwrap().remove(0);
            let value = match field {
                "gcs_endpoint" => bucket.gcs_endpoint.as_deref(),
                _ => bucket.azure_account.as_deref(),
            };
            assert_eq!(value, Some(expected));
            if overrides.contains("local-account") {
                assert_eq!(
                    bucket.azure_endpoint.as_deref(),
                    Some("http://default-azure")
                );
            }
        }
    }

    #[test]
    fn bucket_list_allows_empty_and_rejects_duplicates_and_unsafe_names() {
        let mut cfg = WorkerConfig {
            backend: Some("gcs".into()),
            buckets: Some(Vec::new()),
            ..Default::default()
        };
        assert!(cfg.validate().is_ok());
        assert!(cfg.resolved_buckets().unwrap().is_none());
        for name in [
            "", ".", "..", "a/b", "a\\b", "a?b", "a#b", "a%b", "a b", "a\nb", "a\0b",
        ] {
            cfg.buckets = Some(vec![BucketConfig {
                name: name.into(),
                credentials_source: "iam".into(),
                ..Default::default()
            }]);
            assert!(cfg.validate().is_err(), "accepted invalid bucket name");
        }
        cfg.backend = Some("azure".into());
        cfg.buckets = Some(vec![
            BucketConfig {
                name: "same-container".into(),
                credentials_source: "iam".into(),
                azure_account: Some("first-account".into()),
                ..Default::default()
            },
            BucketConfig {
                name: "same-container".into(),
                credentials_source: "iam".into(),
                azure_account: Some("second-account".into()),
                ..Default::default()
            },
        ]);
        assert!(cfg
            .resolved_buckets()
            .unwrap_err()
            .to_string()
            .contains("duplicate"));
    }

    #[test]
    fn worker_broker_iam_validates_bucket_addressing_without_static_credentials() {
        let patch = WorkerConfigPatch::from_toml(
            r#"
backend = "tc"
s3_region = "ap-shanghai"
s3_endpoint = "https://storage.example"
s3_path_style = false

[broker]
broker_endpoint = "https://broker.example/exchange"
timeout_ms = 17
s3_region = "ap-beijing"
s3_path_style = true

[[buckets]]
name = "first"

[[buckets]]
name = "second"
credentials_source = "aksk"
s3_region = "ap-guangzhou"
s3_path_style = false
"#,
        )
        .unwrap();
        let mut cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
        let (_, buckets) = cfg.resolved_broker().unwrap();
        assert_eq!(buckets.len(), 2);
        assert_eq!(buckets[0].s3_region.as_deref(), Some("ap-beijing"));
        assert_eq!(
            buckets[0].s3_endpoint.as_deref(),
            Some("https://storage.example")
        );
        assert_eq!(buckets[0].s3_path_style, Some(true));
        assert_eq!(buckets[1].s3_region.as_deref(), Some("ap-guangzhou"));
        assert_eq!(buckets[1].s3_path_style, Some(false));
        assert_eq!(buckets[1].credentials_source, "aksk");

        let worker_region = cfg.s3_region.take();
        cfg.validate().unwrap();
        cfg.s3_region = worker_region;
        cfg.broker_origin.s3_region = None;
        let (defaults, _) = cfg.resolved_broker().unwrap();
        assert_eq!(defaults.s3_region.as_deref(), Some("ap-shanghai"));
        cfg.s3_region = None;
        assert!(cfg
            .resolved_broker()
            .unwrap_err()
            .to_string()
            .contains("s3_region"));
    }

    #[test]
    fn broker_azure_origin_defaults_apply_only_to_iam_routes() {
        let patch = WorkerConfigPatch::from_toml(
            r#"
backend = "azure"
azure_account = "workeraccount"
azure_endpoint = "https://storage.example"

[broker]
broker_endpoint = "https://broker.example/exchange"
azure_account = "brokeraccount"

[[buckets]]
name = "first"
credentials_source = "iam"

[[buckets]]
name = "second"
credentials_source = "iam"
azure_account = "bucketaccount"
"#,
        )
        .unwrap();
        let cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
        let (_, buckets) = cfg.resolved_broker().unwrap();
        assert_eq!(buckets[0].azure_account.as_deref(), Some("brokeraccount"));
        assert_eq!(
            buckets[0].azure_endpoint.as_deref(),
            Some("https://storage.example")
        );
        assert_eq!(buckets[1].azure_account.as_deref(), Some("bucketaccount"));

        let buckets = cfg.resolved_buckets().unwrap().unwrap();
        assert_eq!(buckets[0].azure_account.as_deref(), Some("workeraccount"));
        assert_eq!(buckets[1].azure_account.as_deref(), Some("bucketaccount"));
    }

    #[test]
    fn static_broker_timeout_toml_accepts_global_and_per_bucket_settings() {
        for prefix in ["", "[[buckets]]\nname = 'bucket'\n"] {
            let patch = WorkerConfigPatch::from_toml(&format!(
                "backend = 'gcs'\n{prefix}credentials_source = 'broker'\ncredential_broker_url = 'https://broker.example/'\ncredential_broker_request = {{ csp = 'gcp', credentialType = 'iam' }}\ncredential_broker_timeout_ms = 17"
            )).unwrap();
            WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
        }
    }

    #[test]
    fn buckets_reject_all_top_level_credentials_without_inheriting_them() {
        for setting in [
            "credentials_source = 'iam'",
            "s3_access_key_id = 'global-access'",
            "s3_secret_access_key = 'global-secret'",
            "s3_session_token = 'global-session'",
            "gcs_access_key_id = 'global-access'",
            "gcs_secret_access_key = 'global-secret'",
            "azure_shared_key = 'global-secret'",
            "credential_broker_url = 'https://broker.example/global-secret'",
            "credential_broker_request = { token = 'global-secret' }",
            "credential_broker_timeout_ms = 17",
        ] {
            let patch = WorkerConfigPatch::from_toml(&format!(
                "backend = 'gcs'\n{setting}\n[[buckets]]\nname = 'bucket'\ncredentials_source = 'iam'"
            )).unwrap();
            let error =
                WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap_err();
            assert!(error.to_string().contains("top-level"));
            assert!(!format!("{error:?}").contains("global-secret"));
        }
    }

    #[test]
    fn bucket_sources_and_backend_credentials_are_required() {
        for source in ["", "auto", "static", "IAM", " aksk", "broker "] {
            let cfg = WorkerConfig {
                backend: Some("gcs".into()),
                buckets: Some(vec![BucketConfig {
                    name: "bucket".into(),
                    credentials_source: source.into(),
                    ..Default::default()
                }]),
                ..Default::default()
            };
            assert!(cfg.validate().is_err(), "accepted noncanonical source");
        }
        for invalid in [
            "[[buckets]]\ncredentials_source = 'iam'",
            "[[buckets]]\nname = 'bucket'\ncredentials_source = 'iam'\nunknown = 'value'",
        ] {
            assert!(WorkerConfigPatch::from_toml(invalid).is_err());
        }
        for (backend, fields) in [
            ("gcs", ""),
            ("s3", "credentials_source = 'iam'"),
            ("azure", "credentials_source = 'iam'"),
            ("s3", "credentials_source = 'aksk'\ns3_region = 'us-east-1'"),
            ("s3", "credentials_source = 'aksk'\ns3_region = 'us-east-1'\ns3_access_key_id = 'access'\ns3_secret_access_key = ''"),
            ("gcs", "credentials_source = 'aksk'"),
            ("gcs", "credentials_source = 'aksk'\ngcs_access_key_id = 'access'"),
            ("azure", "credentials_source = 'aksk'\nazure_account = 'account'"),
            ("gcs", "credentials_source = 'broker'"),
            ("gcs", "credentials_source = 'broker'\ncredential_broker_url = 'https://broker.example/'"),
            ("gcs", "credentials_source = 'broker'\ncredential_broker_url = ''\ncredential_broker_request = {}"),
        ] {
            let patch = WorkerConfigPatch::from_toml(&format!(
                "backend = '{backend}'\n[[buckets]]\nname = 'bucket'\n{fields}"
            )).unwrap();
            assert!(WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err());
        }
        for (backend, fields) in [
            ("gcs", "credentials_source = 'aksk'\ngcs_access_key_id = 'access'\ngcs_secret_access_key = 'secret'"),
            ("azure", "credentials_source = 'aksk'\nazure_account = 'account'\nazure_shared_key = 'key'"),
            ("gcs", "credentials_source = 'broker'\ncredential_broker_url = 'https://broker.example/'\ncredential_broker_request = { token = 'request' }"),
        ] {
            let patch = WorkerConfigPatch::from_toml(&format!(
                "backend = '{backend}'\n[[buckets]]\nname = 'bucket'\n{fields}"
            )).unwrap();
            WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
        }
    }

    #[test]
    fn bucket_environment_replaces_the_entire_file_array() {
        let file = WorkerConfigPatch::from_toml(
            r#"
backend = "s3"
s3_region = "us-east-1"
[[buckets]]
name = "retained-name"
credentials_source = "aksk"
s3_access_key_id = "file-access"
s3_secret_access_key = "file-secret"
[[buckets]]
name = "removed-name"
credentials_source = "iam"
"#,
        )
        .unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_BUCKETS")
                .then(|| r#"[{"name":"retained-name","credentials_source":"iam"}]"#.into())
        })
        .unwrap();
        let cfg = WorkerConfig::resolve(file.clone(), env, Default::default()).unwrap();
        let buckets = cfg.resolved_buckets().unwrap().unwrap();
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].name, "retained-name");
        assert_eq!(buckets[0].credentials_source, "iam");
        assert_eq!(buckets[0].s3_region.as_deref(), Some("us-east-1"));
        assert!(buckets[0].s3_access_key_id.is_none());
        assert!(buckets[0].s3_secret_access_key.is_none());

        let empty_env = WorkerConfigPatch::from_env_with(|_| None).unwrap();
        let cfg = WorkerConfig::resolve(file.clone(), empty_env, Default::default()).unwrap();
        assert_eq!(cfg.buckets.unwrap().len(), 2);
        let replace_with_empty = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_BUCKETS").then(|| "[]".into())
        })
        .unwrap();
        let cfg = WorkerConfig::resolve(file, replace_with_empty, Default::default()).unwrap();
        assert!(cfg.resolved_buckets().unwrap().is_none());
    }

    #[test]
    fn bucket_debug_and_parse_errors_hide_secrets() {
        let bucket = BucketConfig {
            name: "bucket".into(),
            credentials_source: "iam".into(),
            s3_secret_access_key: Some("s3-secret-marker".to_string().into()),
            s3_session_token: Some("session-secret-marker".to_string().into()),
            gcs_secret_access_key: Some("gcs-secret-marker".to_string().into()),
            azure_shared_key: Some("azure-secret-marker".to_string().into()),
            credential_broker_url: Some("https://broker/secret-marker".to_string().into()),
            credential_broker_request: Some(
                serde_json::json!({"token": "request-secret-marker"}).into(),
            ),
            ..Default::default()
        };
        let cfg = WorkerConfig {
            buckets: Some(vec![bucket.clone()]),
            ..Default::default()
        };
        let patch = WorkerConfigPatch {
            buckets: Some(vec![bucket.clone()]),
            ..Default::default()
        };
        for debug in [
            format!("{bucket:?}"),
            format!("{cfg:?}"),
            format!("{patch:?}"),
        ] {
            assert!(debug.contains("[REDACTED]"));
            assert!(!debug.contains("secret-marker"));
        }
        for input in [
            r#"[{"name":"bucket","credentials_source":"iam","s3_secret_access_key":"secret-marker"}"#,
            r#"[{"name":"bucket","credentials_source":"iam","s3_path_style":"secret-marker"}]"#,
            r#"[{"name":"bucket","credentials_source":"iam","secret-marker":"value"}]"#,
            r#"[{"name":"bucket","credentials_source":"iam","s3_secret_access_key":["secret-marker"]}]"#,
            "null",
            "",
        ] {
            let error = WorkerConfigPatch::from_env_with(|key| {
                (key == "TALON_WORKER_BUCKETS").then(|| input.into())
            })
            .unwrap_err();
            for rendered in [error.to_string(), format!("{error:?}")] {
                assert!(rendered.contains("TALON_WORKER_BUCKETS"));
                assert!(rendered.contains("line"));
                assert!(rendered.contains("column"));
                assert!(!rendered.contains("secret-marker"));
            }
        }
    }

    #[test]
    fn credential_toml_accepts_provider_secrets_and_broker_table() {
        for source in ["aksk", "iam", "broker"] {
            let patch = WorkerConfigPatch::from_toml(&format!(
                r#"
credentials_source = "{source}"
s3_access_key_id = "s3-access"
s3_secret_access_key = "s3-secret-marker"
s3_session_token = "session-secret-marker"
gcs_access_key_id = "gcs-access"
gcs_secret_access_key = "gcs-secret-marker"
azure_shared_key = "azure-secret-marker"
credential_broker_url = "https://broker.example/?token=url-secret-marker"
[credential_broker_request]
token = "request-secret-marker"
ttl = 300
scopes = ["read", "list"]
[credential_broker_request.context]
tenant = "example"
"#
            ))
            .unwrap();
            let patch_debug = format!("{patch:?}");
            let cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
            assert_eq!(cfg.credentials_source.as_deref(), Some(source));
            assert_eq!(cfg.s3_access_key_id.as_deref(), Some("s3-access"));
            assert_eq!(
                cfg.s3_secret_access_key.as_ref().unwrap().expose(),
                "s3-secret-marker"
            );
            assert_eq!(
                cfg.s3_session_token.as_ref().unwrap().expose(),
                "session-secret-marker"
            );
            assert_eq!(cfg.gcs_access_key_id.as_deref(), Some("gcs-access"));
            assert_eq!(
                cfg.gcs_secret_access_key.as_ref().unwrap().expose(),
                "gcs-secret-marker"
            );
            assert_eq!(
                cfg.azure_shared_key.as_ref().unwrap().expose(),
                "azure-secret-marker"
            );
            assert_eq!(
                cfg.credential_broker_url.as_ref().unwrap().expose(),
                "https://broker.example/?token=url-secret-marker"
            );
            assert_eq!(
                cfg.credential_broker_request.as_ref().unwrap().expose(),
                &serde_json::json!({
                    "token": "request-secret-marker",
                    "ttl": 300,
                    "scopes": ["read", "list"],
                    "context": {"tenant": "example"}
                })
            );
            let cfg_debug = format!("{cfg:?}");
            for debug in [&patch_debug, &cfg_debug] {
                assert!(debug.contains("[REDACTED]"));
                for secret in [
                    "s3-secret-marker",
                    "session-secret-marker",
                    "gcs-secret-marker",
                    "azure-secret-marker",
                    "url-secret-marker",
                    "request-secret-marker",
                ] {
                    assert!(!debug.contains(secret), "debug exposed credentials");
                }
            }
        }
    }

    #[test]
    fn broker_table_resolves_with_top_level_aliases_and_environment_overrides() {
        let file_url = "https://file-broker.example/exchange?token=private-marker";
        let env_url = "https://env-broker.example/exchange?token=private-marker";
        let env = WorkerConfigPatch::from_env_with(|key| match key {
            worker_env::CREDENTIAL_ENDPOINT => Some(env_url.to_owned()),
            worker_env::CREDENTIAL_BROKER_TIMEOUT_MS => Some("29".to_owned()),
            _ => None,
        })
        .unwrap();
        for input in [
            format!("credential_endpoint = '{file_url}'\ncredential_broker_timeout_ms = 17"),
            format!(
                "credential_endpoint = 'https://legacy-broker.example/exchange'\ncredential_broker_timeout_ms = 12\n[broker]\nbroker_endpoint = '{file_url}'\ntimeout_ms = 17"
            ),
        ] {
            let file = WorkerConfigPatch::from_toml(&input).unwrap();
            assert!(!format!("{file:?}").contains("private-marker"));
            let config = WorkerConfig::resolve(file.clone(), Default::default(), Default::default())
                .unwrap();
            assert_eq!(config.credential_endpoint.unwrap().expose(), file_url);
            assert_eq!(config.credential_broker_timeout_ms, Some(17));

            let config = WorkerConfig::resolve(file, env.clone(), Default::default()).unwrap();
            assert_eq!(config.credential_endpoint.as_ref().unwrap().expose(), env_url);
            assert_eq!(config.credential_broker_timeout_ms, Some(29));
            assert!(!format!("{config:?}").contains("private-marker"));
            assert!(serde_json::to_value(&config)
                .unwrap()
                .get("credential_endpoint")
                .is_none());
        }

        assert!(WorkerConfigPatch::from_toml(
            "[[broker]]\nbroker_endpoint = 'https://broker.example/'"
        )
        .is_err());
        let invalid = WorkerConfigPatch::from_toml(
            "[broker]\nbroker_endpoint = 'https://private-marker@broker.example/exchange'",
        )
        .unwrap();
        let error = WorkerConfig::resolve(invalid, Default::default(), Default::default())
            .unwrap_err()
            .to_string();
        assert!(error.contains("[broker].broker_endpoint"));
        assert!(!error.contains("private-marker"));
    }

    #[test]
    fn credential_toml_errors_do_not_expose_source_or_values() {
        for invalid in [
            "s3_secret_access_key = \"syntax-secret-marker",
            "s3_secret_access_key = [\"type-secret-marker\"]",
            "block_size = \"type-secret-marker\"",
            "[credential_broker_request]\n\"key-secret-marker\" =",
        ] {
            let error = WorkerConfigPatch::from_toml(invalid).unwrap_err();
            for rendered in [error.to_string(), format!("{error:?}")] {
                assert!(
                    !rendered.contains("secret-marker"),
                    "error exposed a secret"
                );
                assert!(!rendered.contains(invalid), "error exposed source");
                assert!(rendered.contains("bytes"), "error lost its source location");
            }
        }
    }

    #[test]
    fn credential_env_overrides_toml_and_replaces_broker_request() {
        let file = WorkerConfigPatch::from_toml(
            r#"
credentials_source = "aksk"
s3_access_key_id = "file-s3-access"
s3_secret_access_key = "file-s3-secret"
s3_session_token = "file-session"
gcs_access_key_id = "file-gcs-access"
gcs_secret_access_key = "file-gcs-secret"
azure_shared_key = "file-azure-key"
credential_broker_url = "https://file-broker.example/"
[credential_broker_request]
file_only = "must-not-merge"
"#,
        )
        .unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| {
            Some(
                match key {
                    "TALON_ORIGIN_CREDENTIALS_SOURCE" => "broker",
                    "TALON_WORKER_S3_ACCESS_KEY_ID" => "env-s3-access",
                    "TALON_WORKER_S3_SECRET_ACCESS_KEY" => "env-s3-secret",
                    "TALON_WORKER_S3_SESSION_TOKEN" => "env-session",
                    "TALON_WORKER_GCS_ACCESS_KEY_ID" => "env-gcs-access",
                    "TALON_WORKER_GCS_SECRET_ACCESS_KEY" => "env-gcs-secret",
                    "TALON_WORKER_AZURE_SHARED_KEY" => "env-azure-key",
                    "TALON_CREDENTIAL_BROKER_URL" => "https://env-broker.example/",
                    "TALON_CREDENTIAL_BROKER_REQUEST" => r#"{"token":"env-token"}"#,
                    _ => return None,
                }
                .into(),
            )
        })
        .unwrap();
        let cfg = WorkerConfig::resolve(file, env, Default::default()).unwrap();
        assert_eq!(cfg.credentials_source.as_deref(), Some("broker"));
        assert_eq!(cfg.s3_access_key_id.as_deref(), Some("env-s3-access"));
        assert_eq!(
            cfg.s3_secret_access_key.as_ref().unwrap().expose(),
            "env-s3-secret"
        );
        assert_eq!(
            cfg.s3_session_token.as_ref().unwrap().expose(),
            "env-session"
        );
        assert_eq!(cfg.gcs_access_key_id.as_deref(), Some("env-gcs-access"));
        assert_eq!(
            cfg.gcs_secret_access_key.as_ref().unwrap().expose(),
            "env-gcs-secret"
        );
        assert_eq!(
            cfg.azure_shared_key.as_ref().unwrap().expose(),
            "env-azure-key"
        );
        assert_eq!(
            cfg.credential_broker_url.as_ref().unwrap().expose(),
            "https://env-broker.example/"
        );
        assert_eq!(
            cfg.credential_broker_request.as_ref().unwrap().expose(),
            &serde_json::json!({"token": "env-token"})
        );
        let debug = format!("{cfg:?}");
        for secret in [
            "env-s3-secret",
            "env-session",
            "env-gcs-secret",
            "env-azure-key",
            "https://env-broker.example/",
            "env-token",
        ] {
            assert!(!debug.contains(secret), "debug exposed an env secret");
        }
    }

    #[test]
    fn credential_empty_env_preserves_toml_values() {
        let file = WorkerConfigPatch::from_toml(
            r#"
credentials_source = "aksk"
s3_access_key_id = "file-s3-access"
s3_secret_access_key = "file-s3-secret"
s3_session_token = "file-session"
gcs_access_key_id = "file-gcs-access"
gcs_secret_access_key = "file-gcs-secret"
azure_shared_key = "file-azure-key"
credential_broker_url = "https://file-broker.example/"
[credential_broker_request]
token = "file-token"
"#,
        )
        .unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| {
            matches!(
                key,
                "TALON_ORIGIN_CREDENTIALS_SOURCE"
                    | "TALON_WORKER_S3_ACCESS_KEY_ID"
                    | "TALON_WORKER_S3_SECRET_ACCESS_KEY"
                    | "TALON_WORKER_S3_SESSION_TOKEN"
                    | "TALON_WORKER_GCS_ACCESS_KEY_ID"
                    | "TALON_WORKER_GCS_SECRET_ACCESS_KEY"
                    | "TALON_WORKER_AZURE_SHARED_KEY"
                    | "TALON_CREDENTIAL_BROKER_URL"
                    | "TALON_CREDENTIAL_BROKER_REQUEST"
            )
            .then(String::new)
        })
        .unwrap();
        let expected =
            WorkerConfig::resolve(file.clone(), Default::default(), Default::default()).unwrap();
        let cfg = WorkerConfig::resolve(file, env, Default::default()).unwrap();
        assert_eq!(cfg, expected);
    }

    #[test]
    fn credential_broker_env_json_errors_hide_secret_values() {
        let error = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_CREDENTIAL_BROKER_REQUEST")
                .then(|| r#"{"token":"json-secret-marker", "unterminated-secret-marker"#.into())
        })
        .unwrap_err();
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(rendered.contains("TALON_CREDENTIAL_BROKER_REQUEST"));
            assert!(rendered.contains("line"));
            assert!(rendered.contains("column"));
            assert!(!rendered.contains("secret-marker"));
        }
    }

    #[test]
    fn from_env_parses_typed_fields() {
        let map = |k: &str| match k {
            "TALON_WORKER_BLOCK_SIZE" => Some("1048576".to_string()),
            "TALON_WORKER_CACHE_DIRS" => Some("/x:/y:/z".to_string()),
            "TALON_WORKER_ADMIN_LISTEN" => Some("0.0.0.0:9001".to_string()),
            "TALON_WORKER_HEARTBEAT_INTERVAL_MS" => Some("2500".to_string()),
            "TALON_WORKER_AZURE_ENDPOINT" => Some("http://toxiproxy:10000".to_string()),
            "TALON_WORKER_BACKEND_DELAY_MS" => Some("300".to_string()),
            "TALON_WORKER_BACKEND_JITTER_MS" => Some("50".to_string()),
            "TALON_WORKER_BACKEND_THROUGHPUT_BYTES" => Some("1048576".to_string()),
            "TALON_WORKER_L1_CAPACITY_BYTES" => Some("67108864".to_string()),
            "TALON_WORKER_L1_PAGE_SIZE_BYTES" => Some("1048576".to_string()),
            "TALON_WORKER_PAGED_MISS_RUN_CONCURRENCY" => Some("4".to_string()),
            "TALON_WORKER_BACKEND" => Some("s3".to_string()),
            "TALON_WORKER_S3_REGION" => Some("us-east-1".to_string()),
            "TALON_WORKER_S3_PATH_STYLE" => Some("true".to_string()),
            "TALON_WORKER_GCS_ENDPOINT" => Some("http://fake-gcs:4443".to_string()),
            _ => None,
        };
        let patch = WorkerConfigPatch::from_env_with(map).unwrap();
        assert_eq!(patch.block_size, Some(1 << 20));
        assert_eq!(patch.cache_dirs.as_ref().unwrap().len(), 3);
        assert_eq!(patch.admin_listen.as_deref(), Some("0.0.0.0:9001"));
        assert_eq!(patch.heartbeat_interval_ms, Some(2_500));
        assert_eq!(
            patch.azure_endpoint.as_deref(),
            Some("http://toxiproxy:10000")
        );
        assert_eq!(patch.backend_delay_ms, Some(300));
        assert_eq!(patch.backend_jitter_ms, Some(50));
        assert_eq!(patch.backend_throughput_bytes, Some(1 << 20));
        assert_eq!(patch.l1_capacity_bytes, Some(64 << 20));
        assert_eq!(patch.l1_page_size_bytes, Some(1 << 20));
        assert_eq!(patch.paged_miss_run_concurrency, Some(4));
        assert_eq!(patch.backend.as_deref(), Some("s3"));
        assert_eq!(patch.s3_region.as_deref(), Some("us-east-1"));
        assert_eq!(patch.s3_path_style, Some(true));
        assert_eq!(patch.gcs_endpoint.as_deref(), Some("http://fake-gcs:4443"));
        assert!(patch.listen.is_none());

        let bad = |k: &str| (k == "TALON_WORKER_BLOCK_SIZE").then(|| "notanum".to_string());
        assert!(WorkerConfigPatch::from_env_with(bad).is_err());

        // A non-numeric latency knob is a hard error, not silently ignored.
        let bad_delay =
            |k: &str| (k == "TALON_WORKER_BACKEND_DELAY_MS").then(|| "soon".to_string());
        assert!(WorkerConfigPatch::from_env_with(bad_delay).is_err());

        // An invalid bool for s3_path_style is a hard error too.
        let bad_bool = |k: &str| (k == "TALON_WORKER_S3_PATH_STYLE").then(|| "maybe".to_string());
        assert!(WorkerConfigPatch::from_env_with(bad_bool).is_err());
    }

    #[test]
    fn background_config_layers_and_validation() {
        let patch: WorkerConfigPatch = toml::from_str("background_task_concurrency = 1\nbackground_io_concurrency = 2\nbackground_scan_batch_size = 64\nbackground_delete_batch_size = 4\nbackground_io_max_mb_per_sec = 16\nbackground_delete_max_per_sec = 50").unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| match key {
            "TALON_WORKER_BACKGROUND_IO_MAX_MB_PER_SEC" => Some("3".into()),
            "TALON_WORKER_BACKGROUND_DELETE_MAX_PER_SEC" => Some("7".into()),
            _ => None,
        })
        .unwrap();
        let c = WorkerConfig::resolve(patch, env, WorkerConfigPatch::default()).unwrap();
        assert_eq!(
            (
                c.background_task_concurrency,
                c.background_io_concurrency,
                c.background_scan_batch_size,
                c.background_delete_batch_size
            ),
            (1, 2, 64, 4)
        );
        assert_eq!(
            (
                c.background_io_max_mb_per_sec,
                c.background_delete_max_per_sec
            ),
            (3, 7)
        );
        for key in [
            "background_task_concurrency",
            "background_io_concurrency",
            "background_scan_batch_size",
            "background_delete_batch_size",
        ] {
            let patch = toml::from_str(&format!("{key} = 0")).unwrap();
            assert!(WorkerConfig::resolve(
                patch,
                WorkerConfigPatch::default(),
                WorkerConfigPatch::default()
            )
            .is_err());
        }
        let patch = WorkerConfigPatch {
            background_io_max_mb_per_sec: Some(u64::MAX),
            ..Default::default()
        };
        assert!(WorkerConfig::resolve(
            patch,
            WorkerConfigPatch::default(),
            WorkerConfigPatch::default()
        )
        .is_err());
    }

    #[test]
    fn stale_head_limits_layer_and_validate() {
        let file = WorkerConfigPatch::from_toml(
            "stale_gc_head_max_per_sec = 200\nstale_gc_head_concurrency = 8",
        )
        .unwrap();
        assert_eq!(file.stale_gc_head_max_per_sec, Some(200));
        assert_eq!(file.stale_gc_head_concurrency, Some(8));
        let env = WorkerConfigPatch::from_env_with(|key| match key {
            "TALON_WORKER_STALE_GC_HEAD_MAX_PER_SEC" => Some("16".into()),
            "TALON_WORKER_STALE_GC_HEAD_CONCURRENCY" => Some("2".into()),
            _ => None,
        })
        .unwrap();
        let resolved =
            WorkerConfig::resolve(file.clone(), env.clone(), Default::default()).unwrap();
        assert_eq!(resolved.stale_gc_head_max_per_sec, 16);
        assert_eq!(resolved.stale_gc_head_concurrency, 2);
        let overridden = WorkerConfig::resolve(file.clone(), env, file).unwrap();
        assert_eq!(overridden.stale_gc_head_max_per_sec, 200);
        assert_eq!(overridden.stale_gc_head_concurrency, 8);
        let mut config = WorkerConfig {
            stale_gc_head_concurrency: 0,
            ..Default::default()
        };
        assert!(config.validate().is_err());
        config.stale_gc_head_concurrency = 4;
        config.stale_gc_head_max_per_sec = 0;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn stale_gc_config_layers() {
        let file = WorkerConfigPatch::from_toml("stale_gc_enabled = false").unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_STALE_GC_ENABLED").then(|| "true".into())
        })
        .unwrap();
        assert!(WorkerConfig::default().stale_gc_enabled);
        assert!(
            !WorkerConfig::resolve(file.clone(), Default::default(), Default::default())
                .unwrap()
                .stale_gc_enabled
        );
        assert!(
            WorkerConfig::resolve(file.clone(), env.clone(), Default::default())
                .unwrap()
                .stale_gc_enabled
        );
        assert!(
            !WorkerConfig::resolve(file.clone(), env, file)
                .unwrap()
                .stale_gc_enabled
        );
        assert!(WorkerConfigPatch::from_env_with(
            |key| (key == "TALON_WORKER_STALE_GC_ENABLED").then(|| "invalid".into())
        )
        .is_err());
    }

    #[test]
    fn async_eviction_config_layers_and_validation() {
        let file = WorkerConfigPatch::from_toml(
            "async_eviction_enabled = true\nasync_eviction_high_watermark = 0.85\nasync_eviction_low_watermark = 0.75\nasync_eviction_check_interval_minutes = 30",
        ).unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| match key {
            "TALON_WORKER_ASYNC_EVICTION_ENABLED" => Some("false".into()),
            "TALON_WORKER_ASYNC_EVICTION_HIGH_WATERMARK" => Some("0.95".into()),
            "TALON_WORKER_ASYNC_EVICTION_LOW_WATERMARK" => Some("0.7".into()),
            "TALON_WORKER_ASYNC_EVICTION_CHECK_INTERVAL_MINUTES" => Some("1".into()),
            _ => None,
        })
        .unwrap();
        let c = WorkerConfig::resolve(file, env, Default::default()).unwrap();
        assert!(!c.async_eviction_enabled);
        assert_eq!(c.async_eviction_high_watermark, 0.95);
        assert_eq!(c.async_eviction_low_watermark, 0.7);
        assert_eq!(c.async_eviction_check_interval_minutes, 1);
        let d = WorkerConfig::default();
        assert!(d.async_eviction_enabled);
        assert_eq!(
            (
                d.async_eviction_high_watermark,
                d.async_eviction_low_watermark,
                d.async_eviction_check_interval_minutes
            ),
            (0.9, 0.8, 1)
        );
        for setting in [
            "async_eviction_high_watermark = 1.0",
            "async_eviction_high_watermark = nan",
            "async_eviction_high_watermark = inf",
            "async_eviction_low_watermark = nan",
            "async_eviction_low_watermark = 0.0",
            "async_eviction_low_watermark = -0.1",
            "async_eviction_low_watermark = 0.9",
            "async_eviction_low_watermark = 0.95",
            "async_eviction_check_interval_minutes = 0",
        ] {
            let patch = WorkerConfigPatch::from_toml(setting).unwrap();
            assert!(
                WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err(),
                "{setting}"
            );
        }
        let overflow = WorkerConfigPatch {
            async_eviction_check_interval_minutes: Some(u64::MAX),
            ..Default::default()
        };
        assert!(WorkerConfig::resolve(overflow, Default::default(), Default::default()).is_err());
        for key in [
            "TALON_WORKER_ASYNC_EVICTION_ENABLED",
            "TALON_WORKER_ASYNC_EVICTION_HIGH_WATERMARK",
            "TALON_WORKER_ASYNC_EVICTION_LOW_WATERMARK",
            "TALON_WORKER_ASYNC_EVICTION_CHECK_INTERVAL_MINUTES",
        ] {
            assert!(
                WorkerConfigPatch::from_env_with(|k| (k == key).then(|| "bad".into())).is_err()
            );
        }
    }

    #[test]
    fn page_tti_config_layers_and_validation() {
        let file = WorkerConfigPatch::from_toml(
            "l2_page_size_bytes = 1048576\npage_tti_hours = 2\npage_gc_scan_batch_size = 10\n",
        )
        .unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| match key {
            "TALON_WORKER_PAGE_TTI_HOURS" => Some("3".into()),
            "TALON_WORKER_PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES" => Some("2".into()),
            "TALON_WORKER_PAGE_GC_INTERVAL_MINUTES" => Some("15".into()),
            "TALON_WORKER_FILE_CLEANUP_INTERVAL_HOURS" => Some("4".into()),
            "TALON_WORKER_PAGE_GC_SCAN_BATCH_SIZE" => Some("100".into()),
            "TALON_WORKER_PAGE_GC_DELETE_BATCH_SIZE" => Some("5".into()),
            "TALON_WORKER_PAGE_GC_IO_CONCURRENCY" => Some("2".into()),
            _ => None,
        })
        .unwrap();
        let c = WorkerConfig::resolve(file, env, Default::default()).unwrap();
        assert_eq!(
            (
                c.page_tti_hours,
                c.page_access_checkpoint_interval_minutes,
                c.page_gc_interval_minutes
            ),
            (3, 2, 15)
        );
        assert_eq!(
            (
                c.page_gc_scan_batch_size,
                c.page_gc_delete_batch_size,
                c.page_gc_io_concurrency
            ),
            (100, 5, 2)
        );
        let small_tti = WorkerConfig::resolve(
            WorkerConfigPatch::from_toml(
                "page_tti_hours = 1\nl2_page_size_bytes = 0\nsmall_object_threshold_bytes = 1048576",
            )
            .unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        assert!(small_tti.small_object_threshold_bytes > 0);
        assert_eq!(small_tti.page_tti_hours, 1);
        assert_eq!(WorkerConfig::default().page_tti_hours, 0);
        assert_eq!(WorkerConfig::default().page_gc_interval_minutes, 10);
        assert_eq!(WorkerConfig::default().file_cleanup_interval_hours, 1);
        assert_eq!(c.file_cleanup_interval_hours, 4);
        let file = WorkerConfigPatch::from_toml("file_cleanup_interval_hours = 2\n").unwrap();
        assert_eq!(
            WorkerConfig::resolve(file, Default::default(), Default::default())
                .unwrap()
                .file_cleanup_interval_hours,
            2
        );
        for setting in [
            "page_tti_hours = 1\nsmall_object_threshold_bytes = 0",
            "page_gc_interval_minutes = 0",
            "file_cleanup_interval_hours = 0",
            "page_access_checkpoint_interval_minutes = 0",
            "page_gc_scan_batch_size = 0",
            "page_gc_delete_batch_size = 0",
            "page_gc_io_concurrency = 0",
            "l2_page_size_bytes = 1048576\npage_tti_hours = 1\npage_access_checkpoint_interval_minutes = 61",
        ] {
            let patch = WorkerConfigPatch::from_toml(setting).unwrap();
            assert!(
                WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err(),
                "{setting}"
            );
        }
        assert!(WorkerConfigPatch::from_env_with(
            |key| (key == "TALON_WORKER_PAGE_TTI_HOURS").then(|| "bad".into())
        )
        .is_err());
    }

    #[test]
    fn maintenance_duration_units_and_overflow() {
        let config = WorkerConfig::resolve(
            WorkerConfigPatch::from_toml(
                "l2_page_size_bytes = 1048576\npage_tti_hours = 1\npage_access_checkpoint_interval_minutes = 60",
            ).unwrap(),
            Default::default(),
            Default::default(),
        ).unwrap();
        assert_eq!(config.page_access_checkpoint_interval_minutes, 60);
        for key in [
            "TALON_WORKER_PAGE_TTI_HOURS",
            "TALON_WORKER_PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES",
            "TALON_WORKER_PAGE_GC_INTERVAL_MINUTES",
            "TALON_WORKER_FILE_CLEANUP_INTERVAL_HOURS",
            "TALON_WORKER_ASYNC_EVICTION_CHECK_INTERVAL_MINUTES",
        ] {
            let patch =
                WorkerConfigPatch::from_env_with(|k| (k == key).then(|| u64::MAX.to_string()))
                    .unwrap();
            let err =
                WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap_err();
            assert!(err.to_string().contains("overflows"), "{key}: {err}");
        }
        for old_key in [
            "page_tti_ms",
            "page_access_checkpoint_interval_ms",
            "page_gc_interval_ms",
            "file_cleanup_interval_ms",
            "async_eviction_check_interval_secs",
        ] {
            assert!(WorkerConfigPatch::from_toml(&format!("{old_key} = 1")).is_err());
        }
    }

    #[test]
    fn invalid_config_fails_fast() {
        let cli = WorkerConfigPatch {
            small_object_threshold_bytes: Some(0),
            capacity_bytes: Some(1),
            ..Default::default()
        };
        // capacity < block_size
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("capacity_bytes"));

        let cli = WorkerConfigPatch {
            heartbeat_interval_ms: Some(0),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("heartbeat_interval_ms"));

        let cli = WorkerConfigPatch {
            cluster_id: Some("x".repeat(MAX_STATUS_FIELD_BYTES + 1)),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("cluster_id"));

        let cli = WorkerConfigPatch {
            l1_capacity_bytes: Some(1024),
            l1_page_size_bytes: Some(2048),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("l1_page_size_bytes"));

        let cli = WorkerConfigPatch {
            l1_capacity_bytes: Some(1024),
            l1_page_size_bytes: Some(0),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("must be > 0"));

        let cli = WorkerConfigPatch {
            paged_miss_run_concurrency: Some(0),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("paged_miss_run_concurrency"));

        let cli = WorkerConfigPatch {
            block_size: Some(1024),
            small_object_threshold_bytes: Some(0),
            capacity_bytes: Some(1024),
            l1_capacity_bytes: Some(4096),
            l1_page_size_bytes: Some(2048),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("must be <= block_size"));

        let cli = WorkerConfigPatch {
            block_size: Some(1024),
            small_object_threshold_bytes: Some(0),
            capacity_bytes: Some(1024),
            l1_capacity_bytes: Some(4096),
            l1_page_size_bytes: Some(300),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("must be divisible"));
    }

    #[test]
    fn paged_l2_page_size_is_validated_against_block_and_l1() {
        // A page larger than a block cannot be addressed.
        let cli = WorkerConfigPatch {
            block_size: Some(1024),
            small_object_threshold_bytes: Some(0),
            capacity_bytes: Some(1024),
            l2_page_size_bytes: Some(2048),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("l2_page_size_bytes"));

        // A block must divide evenly into pages.
        let cli = WorkerConfigPatch {
            block_size: Some(1024),
            small_object_threshold_bytes: Some(0),
            capacity_bytes: Some(1024),
            l2_page_size_bytes: Some(300),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("must be divisible"));

        // With both tiers on, the page sizes must agree.
        let cli = WorkerConfigPatch {
            block_size: Some(1024),
            small_object_threshold_bytes: Some(0),
            capacity_bytes: Some(1024),
            l1_capacity_bytes: Some(4096),
            l1_page_size_bytes: Some(512),
            l2_page_size_bytes: Some(256),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("must equal l2_page_size_bytes"));

        // Matching page sizes across both tiers is accepted.
        let cli = WorkerConfigPatch {
            block_size: Some(1024),
            small_object_threshold_bytes: Some(0),
            capacity_bytes: Some(1024),
            l1_capacity_bytes: Some(4096),
            l1_page_size_bytes: Some(256),
            l2_page_size_bytes: Some(256),
            ..Default::default()
        };
        let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
        assert_eq!(cfg.l2_page_size_bytes, 256);

        // Zero (the default) keeps whole-block L2 and imposes no constraints.
        let cfg = WorkerConfig::resolve(Default::default(), Default::default(), Default::default())
            .unwrap();
        assert_eq!(cfg.l2_page_size_bytes, 0);
    }

    #[test]
    fn advertise_addr_defaults_to_listen_and_rejects_wildcard() {
        // Unset: advertise defaults to the resolved listen address.
        let cli = WorkerConfigPatch {
            listen: Some("10.0.0.5:7001".into()),
            ..Default::default()
        };
        let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
        assert_eq!(cfg.advertise_addr, "10.0.0.5:7001");

        // Kubernetes injects a bare Pod IP through the Downward API. It inherits
        // the data-plane port so the registered address remains dialable.
        let cli = WorkerConfigPatch {
            listen: Some("0.0.0.0:7101".into()),
            advertise_addr: Some("10.244.1.7".into()),
            ..Default::default()
        };
        let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
        assert_eq!(cfg.advertise_addr, "10.244.1.7:7101");

        let cli = WorkerConfigPatch {
            listen: Some("[::]:7201".into()),
            advertise_addr: Some("fd00::7".into()),
            ..Default::default()
        };
        let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
        assert_eq!(cfg.advertise_addr, "[fd00::7]:7201");

        // A wildcard bind can be used for `listen` as long as `advertise_addr`
        // is a routable address.
        let cli = WorkerConfigPatch {
            listen: Some("0.0.0.0:7001".into()),
            advertise_addr: Some("10.0.0.5:7001".into()),
            ..Default::default()
        };
        let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
        assert_eq!(cfg.advertise_addr, "10.0.0.5:7001");

        // A wildcard advertise address is rejected (unreachable by clients).
        let cli = WorkerConfigPatch {
            advertise_addr: Some("0.0.0.0:7001".into()),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("advertise_addr"));

        // Defaulting advertise from a wildcard `listen` is likewise rejected, so
        // an operator binding 0.0.0.0 without setting advertise fails fast.
        let cli = WorkerConfigPatch {
            listen: Some("0.0.0.0:7001".into()),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("advertise_addr"));

        // Every spelling of the unspecified address is rejected, not just the
        // two string prefixes the old check matched (issue #167).
        for wildcard in [
            "[::]:7001",
            "[::0]:7001",
            "[0:0:0:0:0:0:0:0]:7001",
            "[0000:0000:0000:0000:0000:0000:0000:0000]:7001",
        ] {
            let cli = WorkerConfigPatch {
                advertise_addr: Some(wildcard.into()),
                ..Default::default()
            };
            let err =
                WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
            assert!(
                err.to_string().contains("advertise_addr"),
                "{wildcard} must be rejected as a wildcard"
            );
        }

        // A routable IPv6 address and a hostname:port form are both accepted.
        for ok in ["[2001:db8::1]:7001", "worker-0.svc:7001"] {
            let cli = WorkerConfigPatch {
                advertise_addr: Some(ok.into()),
                ..Default::default()
            };
            let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
            assert_eq!(cfg.advertise_addr, ok);
        }
    }

    #[test]
    fn advertise_addr_from_env() {
        let map = |k: &str| match k {
            "TALON_WORKER_ADVERTISE_ADDR" => Some("worker-1.svc:7001".to_string()),
            _ => None,
        };
        let patch = WorkerConfigPatch::from_env_with(map).unwrap();
        assert_eq!(patch.advertise_addr.as_deref(), Some("worker-1.svc:7001"));
    }

    #[test]
    fn worker_control_tls_composes_file_and_environment_layers() {
        let file = WorkerConfigPatch::from_toml(
            "control_listen = \"127.0.0.1:7002\"\n\
             [control_tls]\n\
             ca_cert_path = \"/tls/ca.pem\"\n\
             cert_path = \"/tls/file-cert.pem\"\n\
             key_path = \"/tls/key.pem\"\n\
             trust_domain = \"prod.example.com\"\n",
        )
        .unwrap();
        let env = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_CONTROL_TLS_CERT_PATH").then(|| "/tls/env-cert.pem".to_string())
        })
        .unwrap();
        let config = WorkerConfig::resolve(file, env, WorkerConfigPatch::default()).unwrap();
        let tls = config.control_tls.expect("control TLS configured");
        assert_eq!(tls.ca_cert_path, PathBuf::from("/tls/ca.pem"));
        assert_eq!(tls.cert_path, PathBuf::from("/tls/env-cert.pem"));
        assert_eq!(tls.key_path, PathBuf::from("/tls/key.pem"));
        assert_eq!(tls.trust_domain, "prod.example.com");

        let partial = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_CONTROL_TLS_KEY_PATH").then(|| "/tls/key.pem".to_string())
        })
        .unwrap();
        let error = WorkerConfig::resolve(
            WorkerConfigPatch::default(),
            partial,
            WorkerConfigPatch::default(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("ca_cert_path"));
    }

    #[test]
    fn fuse_public_schema_defaults_match_runtime_defaults() {
        let config = FuseConfig::default();
        let expected = [
            (
                "mountpoint",
                Some(config.mountpoint.to_str().unwrap().to_owned()),
            ),
            ("coordinator", Some(config.coordinator)),
            ("namespace_prefix", None),
            ("block_size", Some(config.block_size.to_string())),
            (
                "placement_ttl_ms",
                Some(config.placement_ttl_ms.to_string()),
            ),
            (
                "readahead_blocks",
                Some(config.readahead_blocks.to_string()),
            ),
        ];
        assert!(config.namespace_prefix.is_empty());
        for (key, default) in expected {
            let setting = FUSE_ENV_SCHEMA
                .iter()
                .find(|setting| setting.key == key)
                .unwrap();
            assert_eq!(setting.default, default.as_deref(), "{key}");
        }
    }

    #[test]
    fn fuse_namespace_prefix_is_required() {
        let err = FuseConfig::resolve(Default::default(), Default::default(), Default::default())
            .unwrap_err();
        assert!(err.to_string().contains("namespace_prefix"));
    }

    #[test]
    fn fuse_precedence_cli_over_env_over_file_over_default() {
        let file = FuseConfigPatch {
            mountpoint: Some(PathBuf::from("/file/mnt")),
            coordinator: Some("file-coord".into()),
            namespace_prefix: Some("s3/file-bucket".into()),
            block_size: Some(1 << 20),
            ..Default::default()
        };
        let env = FuseConfigPatch {
            coordinator: Some("env-coord".into()),
            readahead_blocks: Some(8),
            ..Default::default()
        };
        let cli = FuseConfigPatch {
            mountpoint: Some(PathBuf::from("/cli/mnt")),
            namespace_prefix: Some("az/cli-container/datasets".into()),
            ..Default::default()
        };
        let cfg = FuseConfig::resolve(file, env, cli).unwrap();
        assert_eq!(cfg.mountpoint, PathBuf::from("/cli/mnt")); // CLI wins
        assert_eq!(cfg.coordinator, "env-coord"); // env beats file
        assert_eq!(cfg.namespace_prefix, "az/cli-container/datasets"); // CLI wins
        assert_eq!(cfg.block_size, 1 << 20); // file beats default
        assert_eq!(cfg.readahead_blocks, 8); // env
        assert_eq!(cfg.placement_ttl_ms, FuseConfig::default().placement_ttl_ms);
        // default
    }

    #[test]
    fn fuse_from_toml_parses_and_rejects_unknown() {
        let patch = FuseConfigPatch::from_toml(
            "mountpoint = \"/mnt/x\"\nnamespace_prefix = \"gcs/models/checkpoints\"\nreadahead_blocks = 16\nplacement_ttl_ms = 250\n",
        )
        .unwrap();
        assert_eq!(
            patch.mountpoint.as_deref(),
            Some(std::path::Path::new("/mnt/x"))
        );
        assert_eq!(patch.readahead_blocks, Some(16));
        assert_eq!(patch.placement_ttl_ms, Some(250));
        assert_eq!(
            patch.namespace_prefix.as_deref(),
            Some("gcs/models/checkpoints")
        );
        assert!(FuseConfigPatch::from_toml("nope = true").is_err());
    }

    #[test]
    fn fuse_from_env_parses_typed_fields() {
        let map = |k: &str| match k {
            "TALON_FUSE_BLOCK_SIZE" => Some("1048576".to_string()),
            "TALON_FUSE_MOUNTPOINT" => Some("/mnt/talon".to_string()),
            "TALON_FUSE_NAMESPACE_PREFIX" => Some("az/container".to_string()),
            "TALON_FUSE_READAHEAD_BLOCKS" => Some("2".to_string()),
            _ => None,
        };
        let patch = FuseConfigPatch::from_env_with(map).unwrap();
        assert_eq!(patch.block_size, Some(1 << 20));
        assert_eq!(
            patch.mountpoint.as_deref(),
            Some(std::path::Path::new("/mnt/talon"))
        );
        assert_eq!(patch.readahead_blocks, Some(2));
        assert_eq!(patch.namespace_prefix.as_deref(), Some("az/container"));
        assert!(patch.coordinator.is_none());

        let bad = |k: &str| (k == "TALON_FUSE_PLACEMENT_TTL_MS").then(|| "NaN".to_string());
        assert!(FuseConfigPatch::from_env_with(bad).is_err());
    }

    #[test]
    fn fuse_invalid_config_fails_fast() {
        let cli = FuseConfigPatch {
            namespace_prefix: Some("az/container".into()),
            block_size: Some(0),
            ..Default::default()
        };
        let err = FuseConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("block_size"));
    }

    #[test]
    fn fuse_namespace_prefix_requires_backend_and_bucket() {
        for invalid in [
            "",
            "unknown/bucket",
            "azure/container",
            "s3",
            "gcs/",
            "//az/container",
            "s3/./key",
            "s3/../key",
            "s3/bucket/",
            "s3/bucket//dir",
            "s3/bucket/./dir",
            "s3/bucket/../dir",
            "s3/bucket/dir//",
            "s3/buck\0et/dir",
        ] {
            let cli = FuseConfigPatch {
                namespace_prefix: Some(invalid.into()),
                ..Default::default()
            };
            let err = FuseConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
            assert!(
                err.to_string().contains("namespace_prefix"),
                "unexpected error for {invalid:?}: {err}"
            );
        }

        for valid in [
            "s3/bucket",
            "gcs/bucket/dir",
            "gcs/bucket/dir/",
            "az/container",
            "/az/container/prefix",
            "/az/container/prefix/",
        ] {
            let cli = FuseConfigPatch {
                namespace_prefix: Some(valid.into()),
                ..Default::default()
            };
            let cfg = FuseConfig::resolve(Default::default(), Default::default(), cli).unwrap();
            assert_eq!(cfg.namespace_prefix, valid);
        }

        let too_long = format!("s3/bucket/{}", "x".repeat(256));
        let cli = FuseConfigPatch {
            namespace_prefix: Some(too_long),
            ..Default::default()
        };
        let err = FuseConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(err.to_string().contains("255"), "{err}");
    }
}

#[cfg(test)]
mod namespace_tests {
    use super::*;
    #[test]
    fn reserved_namespace_names_fail_configuration_validation() {
        for name in ["worker_identity", ".worker.lock", ".paged-catalog"] {
            let mut cfg = WorkerConfig::default();
            cfg.namespaces
                .insert(name.into(), NamespaceCacheConfig::default());
            assert!(cfg.validate().unwrap_err().to_string().contains("reserved"));
        }
    }

    #[test]
    fn namespaces_cannot_override_block_size() {
        for name in ["default", "analytics"] {
            let error = WorkerConfigPatch::from_toml(&format!(
                "[namespaces.{name}]\nblock_size = 67108864\n"
            ))
            .unwrap_err();
            assert!(error.to_string().contains("invalid config file"), "{error}");
        }
    }

    #[test]
    fn namespace_overrides_inherit_and_validate_complete_geometry() {
        let cfg = WorkerConfig::default();
        let mut cfg = cfg;
        let patch = WorkerConfigPatch::from_toml(
            r#"
[namespaces.acme]
l2_page_size_bytes = 1048576
page_tti_hours = 2
[namespaces.default]
l2_page_size_bytes = 2097152
page_tti_hours = 4
"#,
        )
        .unwrap();
        cfg.namespaces = patch.namespaces.unwrap();
        cfg.validate().unwrap();
        let acme = cfg
            .for_namespace(&crate::NamespaceId::named("acme"))
            .unwrap();
        assert_eq!(acme.block_size, cfg.block_size);
        assert_eq!(acme.l2_page_size_bytes, 1048576);
        assert_eq!(acme.page_tti_hours, 2);
        assert_eq!(acme.capacity_bytes, cfg.capacity_bytes);
        assert_eq!(
            cfg.for_namespace(&crate::NamespaceId::Unattributed)
                .unwrap()
                .block_size,
            cfg.block_size
        );
        assert_eq!(
            cfg.for_namespace(&crate::NamespaceId::named("unknown"))
                .unwrap()
                .block_size,
            cfg.block_size
        );
        cfg.namespaces.get_mut("acme").unwrap().l2_page_size_bytes = Some(3);
        assert!(cfg.validate().is_err());
        cfg.namespaces.clear();
        cfg.namespaces
            .insert("../escape".into(), NamespaceCacheConfig::default());
        assert!(cfg.validate().is_err());
    }
}
