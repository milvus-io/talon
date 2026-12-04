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

// Keep typed defaults and their public schema text in sync.
macro_rules! scalar_defaults {
    ($($name:ident: $ty:ty = $value:literal),* $(,)?) => {
        $(pub const $name: $ty = $value;)*
        pub(super) mod text {
            $(pub const $name: &str = stringify!($value);)*
        }
    };
}

mod buckets;
mod fuse;
#[cfg(test)]
mod namespace_tests;
#[cfg(test)]
mod tests;
mod worker_patch;
mod worker_validation;

pub use buckets::{BrokerConfig, BucketConfig};
#[cfg(test)]
use fuse::fuse_env;
pub use fuse::{FuseConfig, FuseConfigPatch, FUSE_ENV_SCHEMA};
use worker_patch::worker_env;
pub use worker_patch::{worker_startup, WorkerConfigPatch, WORKER_ENV_SCHEMA};
use worker_validation::checked_duration_ms;
pub use worker_validation::validate_page_tti;
pub(crate) use worker_validation::{
    checked_tti_ms, validate_batch_size, validate_eviction_watermarks,
    validate_namespace_config_count, validate_worker_rate_limits,
};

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
