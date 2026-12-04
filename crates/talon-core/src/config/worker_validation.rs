use super::*;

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

pub(super) fn checked_duration_ms(name: &str, value: u64, unit: u64) -> Result<u64> {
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
