use super::*;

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
