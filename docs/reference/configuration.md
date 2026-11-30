# Configuration reference

> **Generated file — do not edit by hand.** Produced from the `ConfigVar` schema tables in the code by `talon-gen-config-docs`; CI fails if it drifts. To change it, edit the schema next to the parser and regenerate.

Every setting is resolved from four layers, highest precedence first: **CLI flag** > **environment variable** > **config file (TOML)** > **default**. Each setting below lists its environment variable, default, and CLI flag (when it has one); environment variables always apply. Secrets are read only from the environment and are never written to a config file or logged.

## Coordinator

### `listen`

Control-plane bind address (workers/clients).

- **Environment variable:** `TALON_COORDINATOR_LISTEN`
- **Default:** `127.0.0.1:7000`
- **CLI flag:** `--listen`

### `control_listen`

Dedicated worker-service mTLS bind address; requires [control_tls].

- **Environment variable:** `TALON_COORDINATOR_CONTROL_LISTEN`
- **Default:** none
- **CLI flag:** `--control-listen`

### `admin_listen`

Admin HTTP bind address: metrics, health, API, UI.

- **Environment variable:** `TALON_COORDINATOR_ADMIN_LISTEN`
- **Default:** `127.0.0.1:8000`
- **CLI flag:** `--admin-listen`

### `admin_advertise`

Admin address advertised in node status.

- **Environment variable:** `TALON_COORDINATOR_ADMIN_ADVERTISE`
- **Default:** `<admin_listen>`
- **CLI flag:** `--admin-advertise`

### `cluster_id`

Logical cluster identity.

- **Environment variable:** `TALON_COORDINATOR_CLUSTER_ID`
- **Default:** `default`
- **CLI flag:** `--cluster-id`

### `node_id`

Stable coordinator node identity.

- **Environment variable:** `TALON_COORDINATOR_NODE_ID`
- **Default:** `<listen>`
- **CLI flag:** `--node-id`

### `control_tls.ca_cert_path`

PEM CA bundle for the privileged coordinator-worker mTLS channel.

- **Environment variable:** `TALON_COORDINATOR_CONTROL_TLS_CA_CERT_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `control_tls.cert_path`

PEM coordinator certificate chain for the privileged mTLS channel.

- **Environment variable:** `TALON_COORDINATOR_CONTROL_TLS_CERT_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `control_tls.key_path`

PEM coordinator private-key file path; key bytes never enter configuration.

- **Environment variable:** `TALON_COORDINATOR_CONTROL_TLS_KEY_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `control_tls.trust_domain`

Lowercase DNS trust domain required in peer workload URI SANs.

- **Environment variable:** `TALON_COORDINATOR_CONTROL_TLS_TRUST_DOMAIN`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `namespace_policy_path`

Mounted static object namespace authorization policy (TOML).

- **Environment variable:** `TALON_COORDINATOR_NAMESPACE_POLICY_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `state_backend`

Shared-state backend: memory | etcd | kubernetes.

- **Environment variable:** `TALON_COORDINATOR_STATE_BACKEND`
- **Default:** `memory`
- **CLI flag:** `--state-backend`

### `ha_enabled`

Enable active-active mode; rejects the memory backend.

- **Environment variable:** `TALON_COORDINATOR_HA_ENABLED`
- **Default:** `false`
- **CLI flag:** `--ha-enabled`

### `coordinator_replicas`

Expected coordinator replica count.

- **Environment variable:** `TALON_COORDINATOR_REPLICAS`
- **Default:** `1`
- **CLI flag:** `--coordinator-replicas`

### `heartbeat_interval_ms`

Node heartbeat interval (ms).

- **Environment variable:** `TALON_COORDINATOR_HEARTBEAT_INTERVAL_MS`
- **Default:** `5000`
- **CLI flag:** `--heartbeat-interval-ms`

### `unhealthy_after_ms`

Silence before a node is unhealthy and last-good membership grace (ms); must exceed heartbeat.

- **Environment variable:** `TALON_COORDINATOR_UNHEALTHY_AFTER_MS`
- **Default:** `15000`
- **CLI flag:** `--unhealthy-after-ms`

### `lease_ttl_ms`

Node lease TTL (ms); must exceed unhealthy_after.

- **Environment variable:** `TALON_COORDINATOR_LEASE_TTL_MS`
- **Default:** `30000`
- **CLI flag:** `--lease-ttl-ms`

### `request_timeout_ms`

Deadline for one authoritative backend operation (ms).

- **Environment variable:** `TALON_COORDINATOR_REQUEST_TIMEOUT_MS`
- **Default:** `3000`
- **CLI flag:** `--request-timeout-ms`

### `(env only)` 🔒

Bearer token (>= 16 chars) enabling API/UI authentication; unset disables auth.

- **Environment variable:** `TALON_COORDINATOR_AUTH_TOKEN`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `(env only)`

Reserved for X-Forwarded-For audit attribution; currently inert because request audit logging is not implemented.

- **Environment variable:** `TALON_COORDINATOR_TRUST_FORWARDED`
- **Default:** `false`
- **CLI flag:** not settable via CLI (config file or environment only)

### `etcd.endpoints`

Comma-separated etcd host:port endpoints.

- **Environment variable:** `TALON_COORDINATOR_ETCD_ENDPOINTS`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `etcd.username`

etcd username (requires password).

- **Environment variable:** `TALON_COORDINATOR_ETCD_USERNAME`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `etcd.password` 🔒

etcd password; keep in a Secret, not the config file.

- **Environment variable:** `TALON_COORDINATOR_ETCD_PASSWORD`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `etcd.tls.ca_cert_path`

PEM CA certificate path; enables TLS.

- **Environment variable:** `TALON_COORDINATOR_ETCD_CA_CERT_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `etcd.tls.client_cert_path`

PEM client certificate path; mutual TLS.

- **Environment variable:** `TALON_COORDINATOR_ETCD_CLIENT_CERT_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `etcd.tls.client_key_path`

PEM client key path; mutual TLS.

- **Environment variable:** `TALON_COORDINATOR_ETCD_CLIENT_KEY_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `metadata.endpoints`

Comma-separated etcd endpoints for the optional metadata store (TMS). Unset means no TMS: hard links and locks are refused with a distinct errno rather than approximated (ADR 0003 §4).

- **Environment variable:** `TALON_COORDINATOR_METADATA_ENDPOINTS`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `metadata.prefix`

Keyspace prefix for metadata-store records. Must stay disjoint from the cluster-state prefix; the two stores have different durability invariants (ADR 0003 §7).

- **Environment variable:** `TALON_COORDINATOR_METADATA_PREFIX`
- **Default:** `/talon-metadata`
- **CLI flag:** not settable via CLI (config file or environment only)

### `kubernetes.namespace`

Namespace holding Talon Lease objects.

- **Environment variable:** `TALON_COORDINATOR_K8S_NAMESPACE`
- **Default:** `talon`
- **CLI flag:** not settable via CLI (config file or environment only)

## Worker

### `listen`

Data-plane bind address.

- **Environment variable:** `TALON_WORKER_LISTEN`
- **Default:** `127.0.0.1:7001`
- **CLI flag:** `--listen`

### `advertise_addr`

Routable address advertised to the coordinator.

- **Environment variable:** `TALON_WORKER_ADVERTISE_ADDR`
- **Default:** `<listen>`
- **CLI flag:** `--advertise-addr`

### `admin_listen`

Admin HTTP bind address: metrics, health, status.

- **Environment variable:** `TALON_WORKER_ADMIN_LISTEN`
- **Default:** `127.0.0.1:8001`
- **CLI flag:** `--admin-listen`

### `coordinator`

Coordinator control-plane address to register with.

- **Environment variable:** `TALON_WORKER_COORDINATOR`
- **Default:** `127.0.0.1:7000`
- **CLI flag:** `--coordinator`

### `control_listen`

Dedicated mTLS control bind address; requires [control_tls].

- **Environment variable:** `TALON_WORKER_CONTROL_LISTEN`
- **Default:** none
- **CLI flag:** `--control-listen`

### `cluster_id`

Logical cluster advertised in status.

- **Environment variable:** `TALON_WORKER_CLUSTER_ID`
- **Default:** `default`
- **CLI flag:** `--cluster-id`

### `node_id`

Persistent cache-directory identity. An explicit ID must match worker_identity; required when importing a nonempty legacy directory.

- **Environment variable:** `TALON_WORKER_NODE_ID`
- **Default:** `<persisted worker_identity or generated ID>`
- **CLI flag:** `--node-id`

### `control_tls.ca_cert_path`

PEM CA bundle for the privileged coordinator-worker mTLS channel.

- **Environment variable:** `TALON_WORKER_CONTROL_TLS_CA_CERT_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `control_tls.cert_path`

PEM worker certificate chain for the privileged mTLS channel.

- **Environment variable:** `TALON_WORKER_CONTROL_TLS_CERT_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `control_tls.key_path`

PEM worker private-key file path; key bytes never enter configuration.

- **Environment variable:** `TALON_WORKER_CONTROL_TLS_KEY_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `control_tls.trust_domain`

Lowercase DNS trust domain required in peer workload URI SANs.

- **Environment variable:** `TALON_WORKER_CONTROL_TLS_TRUST_DOMAIN`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `namespace_policy_path`

Mounted static object namespace authorization policy (TOML).

- **Environment variable:** `TALON_WORKER_NAMESPACE_POLICY_PATH`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `heartbeat_interval_ms`

Heartbeat interval (ms); detected control failures have a three-interval grace, capped at 15s.

- **Environment variable:** `TALON_WORKER_HEARTBEAT_INTERVAL_MS`
- **Default:** `5000`
- **CLI flag:** `--heartbeat-interval-ms`

### `block_size`

Logical block size (bytes).

- **Environment variable:** `TALON_WORKER_BLOCK_SIZE`
- **Default:** `268435456`
- **CLI flag:** `--block-size`

### `cache_dirs`

Colon-separated cache directories.

- **Environment variable:** `TALON_WORKER_CACHE_DIRS`
- **Default:** `/var/cache/talon`
- **CLI flag:** not settable via CLI (config file or environment only)

### `reset_incompatible_cache`

On incompatible cache geometry, layout, or metadata format, delete cached data and metadata in the first cache directory and start with an empty cache. Preserve the persisted Worker ID, including across interrupted resets, and update its cache geometry after cleanup. A conflicting explicit node_id, cluster mismatch, or invalid Worker identity aborts startup without deleting data and requires operator intervention. Compatible caches are retained. Keeps the directory lock and filesystem lost+found directory; does not change coordinator membership or origin data. Lock, permission, capacity and ordinary I/O failures still abort startup. Interrupted resets require this option to finish. Destructive; enabled by default. Set false to reject incompatible cache state without clearing it.

- **Environment variable:** `TALON_WORKER_RESET_INCOMPATIBLE_CACHE`
- **Default:** `true`
- **CLI flag:** `--reset-incompatible-cache`

### `capacity_bytes`

Worker cache capacity (bytes). Startup fails if this exceeds the total filesystem capacity of the first cache directory (the active cache root), or if capacity cannot be queried. This checks total size, not free space or per-directory quotas; leave headroom for metadata and other files.

- **Environment variable:** `TALON_WORKER_CAPACITY_BYTES`
- **Default:** `68719476736`
- **CLI flag:** not settable via CLI (config file or environment only)

### `whole_fd_cache_capacity`

Worker-wide whole-block cached FD limit shared by all namespaces; 0 disables caching. Startup-only; active readers and sockets need additional FDs.

- **Environment variable:** `TALON_WORKER_WHOLE_FD_CACHE_CAPACITY`
- **Default:** `1024`
- **CLI flag:** not settable via CLI (config file or environment only)

### `page_fd_cache_capacity`

Worker-wide paged cached FD limit shared by all namespaces; 0 disables caching. Startup-only; active readers and sockets need additional FDs.

- **Environment variable:** `TALON_WORKER_PAGE_FD_CACHE_CAPACITY`
- **Default:** `16384`
- **CLI flag:** not settable via CLI (config file or environment only)

### `background_task_concurrency`

Maximum concurrently running background maintenance tasks.

- **Environment variable:** `TALON_WORKER_BACKGROUND_TASK_CONCURRENCY`
- **Default:** `2`
- **CLI flag:** not settable via CLI (config file or environment only)

### `background_io_concurrency`

Shared local disk I/O concurrency for background maintenance, including page and Small Store GC. Page GC pays deletion charges before taking an I/O slot.

- **Environment variable:** `TALON_WORKER_BACKGROUND_IO_CONCURRENCY`
- **Default:** `4`
- **CLI flag:** not settable via CLI (config file or environment only)

### `background_scan_batch_size`

Maximum entries scanned per watermark eviction or stale GC batch.

- **Environment variable:** `TALON_WORKER_BACKGROUND_SCAN_BATCH_SIZE`
- **Default:** `65536`
- **CLI flag:** not settable via CLI (config file or environment only)

### `background_delete_batch_size`

Maximum deletion candidates per watermark eviction or stale GC batch.

- **Environment variable:** `TALON_WORKER_BACKGROUND_DELETE_BATCH_SIZE`
- **Default:** `1024`
- **CLI flag:** not settable via CLI (config file or environment only)

### `background_io_max_mb_per_sec`

Shared background disk read/write MB/s (decimal); zero disables throttling.

- **Environment variable:** `TALON_WORKER_BACKGROUND_IO_MAX_MB_PER_SEC`
- **Default:** `8`
- **CLI flag:** not settable via CLI (config file or environment only)

### `background_delete_max_per_sec`

Shared background deletion work items per second; zero disables throttling.

- **Environment variable:** `TALON_WORKER_BACKGROUND_DELETE_MAX_PER_SEC`
- **Default:** `1024`
- **CLI flag:** not settable via CLI (config file or environment only)

### `stale_gc_enabled`

Check blocks idle over 24 hours for deleted backend objects; cache successful checks for 24 hours.

- **Environment variable:** `TALON_WORKER_STALE_GC_ENABLED`
- **Default:** `true`
- **CLI flag:** not settable via CLI (config file or environment only)

### `stale_gc_head_concurrency`

Maximum concurrent backend HEAD checks in stale GC.

- **Environment variable:** `TALON_WORKER_STALE_GC_HEAD_CONCURRENCY`
- **Default:** `4`
- **CLI flag:** not settable via CLI (config file or environment only)

### `stale_gc_head_max_per_sec`

Backend HEAD requests per second for stale GC; zero disables throttling.

- **Environment variable:** `TALON_WORKER_STALE_GC_HEAD_MAX_PER_SEC`
- **Default:** `32`
- **CLI flag:** not settable via CLI (config file or environment only)

### `async_eviction_enabled`

Enable background eviction at cache occupancy watermarks.

- **Environment variable:** `TALON_WORKER_ASYNC_EVICTION_ENABLED`
- **Default:** `true`
- **CLI flag:** not settable via CLI (config file or environment only)

### `async_eviction_high_watermark`

Start background eviction at this fraction of capacity_bytes.

- **Environment variable:** `TALON_WORKER_ASYNC_EVICTION_HIGH_WATERMARK`
- **Default:** `0.9`
- **CLI flag:** not settable via CLI (config file or environment only)

### `async_eviction_low_watermark`

Stop background eviction at or below this fraction of capacity_bytes.

- **Environment variable:** `TALON_WORKER_ASYNC_EVICTION_LOW_WATERMARK`
- **Default:** `0.8`
- **CLI flag:** not settable via CLI (config file or environment only)

### `async_eviction_check_interval_minutes`

Background cache occupancy check interval in minutes.

- **Environment variable:** `TALON_WORKER_ASYNC_EVICTION_CHECK_INTERVAL_MINUTES`
- **Default:** `1`
- **CLI flag:** not settable via CLI (config file or environment only)

### `l1_capacity_bytes`

L1 DRAM cache capacity in bytes; 0 disables L1.

- **Environment variable:** `TALON_WORKER_L1_CAPACITY_BYTES`
- **Default:** `0`
- **CLI flag:** not settable via CLI (config file or environment only)

### `l1_page_size_bytes`

Fixed L1 DRAM page size in bytes.

- **Environment variable:** `TALON_WORKER_L1_PAGE_SIZE_BYTES`
- **Default:** `262144`
- **CLI flag:** not settable via CLI (config file or environment only)

### `l2_page_size_bytes`

L2 page size in bytes; 0 keeps whole-block L2, non-zero enables paged L2.

- **Environment variable:** `TALON_WORKER_L2_PAGE_SIZE_BYTES`
- **Default:** `0`
- **CLI flag:** not settable via CLI (config file or environment only)

### `small_object_threshold_bytes`

Upper exclusive object size for packed storage; defaults to 1 MiB. Zero disables the engine. Changing this value makes existing routing incompatible; reset_incompatible_cache controls whether startup clears it.

- **Environment variable:** `TALON_WORKER_SMALL_OBJECT_THRESHOLD_BYTES`
- **Default:** `1048576`
- **CLI flag:** not settable via CLI (config file or environment only)

### `small_object_segment_bytes`

Target packed segment size, including its index.

- **Environment variable:** `TALON_WORKER_SMALL_OBJECT_SEGMENT_BYTES`
- **Default:** `67108864`
- **CLI flag:** not settable via CLI (config file or environment only)

### `ownership_gc_enabled`

Reclaim misplaced cache blocks on membership changes and hourly admission checks.

- **Environment variable:** `TALON_WORKER_OWNERSHIP_GC_ENABLED`
- **Default:** `true`
- **CLI flag:** not settable via CLI (config file or environment only)

### `ownership_gc_replicas`

Number of placement candidates to retain; must cover every reader replica count.

- **Environment variable:** `TALON_WORKER_OWNERSHIP_GC_REPLICAS`
- **Default:** `1`
- **CLI flag:** not settable via CLI (config file or environment only)

### `page_tti_hours`

Page time to idle in hours; 0 disables idle expiration.

- **Environment variable:** `TALON_WORKER_PAGE_TTI_HOURS`
- **Default:** `0`
- **CLI flag:** not settable via CLI (config file or environment only)

### `page_access_checkpoint_interval_minutes`

Dirty page access checkpoint interval in minutes.

- **Environment variable:** `TALON_WORKER_PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES`
- **Default:** `1`
- **CLI flag:** not settable via CLI (config file or environment only)

### `page_gc_interval_minutes`

Delay between complete page GC passes in minutes.

- **Environment variable:** `TALON_WORKER_PAGE_GC_INTERVAL_MINUTES`
- **Default:** `10`
- **CLI flag:** not settable via CLI (config file or environment only)

### `file_cleanup_interval_hours`

Delay between complete file cleanup passes in hours, independent of page GC.

- **Environment variable:** `TALON_WORKER_FILE_CLEANUP_INTERVAL_HOURS`
- **Default:** `1`
- **CLI flag:** not settable via CLI (config file or environment only)

### `page_gc_scan_batch_size`

Maximum entries per watermark eviction or stale GC batch; does not limit page GC or file cleanup.

- **Environment variable:** `TALON_WORKER_PAGE_GC_SCAN_BATCH_SIZE`
- **Default:** `65536`
- **CLI flag:** not settable via CLI (config file or environment only)

### `page_gc_delete_batch_size`

Maximum deletion candidates per watermark eviction or stale GC batch; does not limit page GC or file cleanup.

- **Environment variable:** `TALON_WORKER_PAGE_GC_DELETE_BATCH_SIZE`
- **Default:** `1024`
- **CLI flag:** not settable via CLI (config file or environment only)

### `page_gc_io_concurrency`

Maximum concurrent deletion tasks within a page GC batch. This also sizes the fallback I/O semaphore for runtimes without a shared background budget.

- **Environment variable:** `TALON_WORKER_PAGE_GC_IO_CONCURRENCY`
- **Default:** `4`
- **CLI flag:** not settable via CLI (config file or environment only)

### `paged_miss_run_concurrency`

Maximum independent paged-miss runs fetched concurrently per read.

- **Environment variable:** `TALON_WORKER_PAGED_MISS_RUN_CONCURRENCY`
- **Default:** `8`
- **CLI flag:** not settable via CLI (config file or environment only)

### `load_inflight_bytes`

Worker-wide LOAD payload byte budget through cache commit; excludes L1 and transport overhead. Must fit one L2 page in paged mode or one block in whole-block mode.

- **Environment variable:** `TALON_WORKER_LOAD_INFLIGHT_BYTES`
- **Default:** `1073741824`
- **CLI flag:** not settable via CLI (config file or environment only)

### `backend`

Object-store backend and default Broker IAM cloud. Accepts `aws` or `s3`, `gcs` or `gcp`, `az`, `azure` or `blob`, `oss` or `ali`, and `cos` or `tc`.

- **Environment variable:** `TALON_WORKER_BACKEND`
- **Default:** `azure`
- **CLI flag:** not settable via CLI (config file or environment only)

### `azure_account`

Azure blob storage account name (required to serve data).

- **Environment variable:** `TALON_WORKER_AZURE_ACCOUNT`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `azure_endpoint`

Azure endpoint host override (emulator/proxy); enables path-style addressing.

- **Environment variable:** `TALON_WORKER_AZURE_ENDPOINT`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `backend_delay_ms`

Synthetic base backend latency in ms (test/latency lab).

- **Environment variable:** `TALON_WORKER_BACKEND_DELAY_MS`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `backend_jitter_ms`

Synthetic per-request latency jitter upper bound in ms (test/latency lab).

- **Environment variable:** `TALON_WORKER_BACKEND_JITTER_MS`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `backend_throughput_bytes`

Synthetic backend bandwidth ceiling in bytes/sec (test/latency lab).

- **Environment variable:** `TALON_WORKER_BACKEND_THROUGHPUT_BYTES`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `backend_max_retries`

Retries after the first attempt for a transient backend failure (0 disables).

- **Environment variable:** `TALON_WORKER_BACKEND_MAX_RETRIES`
- **Default:** `3`
- **CLI flag:** not settable via CLI (config file or environment only)

### `backend_retry_base_ms`

Exponential backoff base in ms; the wait is jittered over [0, base * 2^attempt].

- **Environment variable:** `TALON_WORKER_BACKEND_RETRY_BASE_MS`
- **Default:** `100`
- **CLI flag:** not settable via CLI (config file or environment only)

### `backend_retry_max_delay_ms`

Ceiling on a single backoff wait in ms; also clamps an origin Retry-After hint.

- **Environment variable:** `TALON_WORKER_BACKEND_RETRY_MAX_DELAY_MS`
- **Default:** `5000`
- **CLI flag:** not settable via CLI (config file or environment only)

### `backend_timeout_floor_ms`

Fixed part of the per-attempt backend deadline in ms (connect + first byte).

- **Environment variable:** `TALON_WORKER_BACKEND_TIMEOUT_FLOOR_MS`
- **Default:** `5000`
- **CLI flag:** not settable via CLI (config file or environment only)

### `backend_min_throughput_bytes`

Throughput floor in bytes/sec used to extend the deadline by transfer size (0 = flat).

- **Environment variable:** `TALON_WORKER_BACKEND_MIN_THROUGHPUT_BYTES`
- **Default:** `10485760 (10 MiB/s)`
- **CLI flag:** not settable via CLI (config file or environment only)

### `data_plane_rings`

io_uring rings for the data plane; 0 = one per core. Falls back to Tokio if io_uring is unavailable.

- **Environment variable:** `TALON_WORKER_DATA_PLANE_RINGS`
- **Default:** `0`
- **CLI flag:** `--data-plane-rings`

### `data_plane_connections_per_thread`

Worker-global connection budget per data-plane thread. Total capacity is this value times the resolved io_uring ring count, or the Tokio worker-thread count on fallback. Includes idle connections; must be greater than zero.

- **Environment variable:** `TALON_WORKER_DATA_PLANE_CONNECTIONS_PER_THREAD`
- **Default:** `8192`
- **CLI flag:** `--data-plane-connections-per-thread`

### `s3_region`

Storage region for S3 and S3-compatible backends.

- **Environment variable:** `TALON_WORKER_S3_REGION`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `s3_endpoint`

S3 endpoint host override (MinIO/LocalStack); http:// selects plaintext.

- **Environment variable:** `TALON_WORKER_S3_ENDPOINT`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `s3_access_key_id`

S3 access key id (the secret key is env-only).

- **Environment variable:** `TALON_WORKER_S3_ACCESS_KEY_ID`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `s3_path_style`

S3 path-style addressing (true for most S3-compatible emulators).

- **Environment variable:** `TALON_WORKER_S3_PATH_STYLE`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `gcs_endpoint`

GCS endpoint host override (fake-gcs-server); http:// selects plaintext.

- **Environment variable:** `TALON_WORKER_GCS_ENDPOINT`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `(env only)` 🔒

S3 secret access key; env-only, never from a config file or logged.

- **Environment variable:** `TALON_WORKER_S3_SECRET_ACCESS_KEY`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `(env only)` 🔒

S3 STS session token; env-only, never from a config file or logged.

- **Environment variable:** `TALON_WORKER_S3_SESSION_TOKEN`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `(env only)` 🔒

GCS OAuth2 bearer token; env-only, never from a config file or logged.

- **Environment variable:** `TALON_WORKER_GCS_BEARER_TOKEN`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `(env only)` 🔒

Azure SAS token; env-only, never from a config file or logged.

- **Environment variable:** `TALON_WORKER_AZURE_SAS`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `broker.broker_endpoint`

Full HTTP(S) Broker URL for requests without their own Broker URL. Requests without Broker parameters use Pod IAM. Accepts the top-level credential_endpoint alias. A watched Worker config can replace an existing URL. Enabling or disabling the default Broker requires a restart.

- **Environment variable:** `TALON_WORKER_CREDENTIAL_ENDPOINT`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `broker.timeout_ms`

Positive per-attempt Broker credential exchange timeout in ms. Accepts the top-level credential_broker_timeout_ms alias. Storage I/O timeouts are configured separately.

- **Environment variable:** `TALON_CREDENTIAL_BROKER_TIMEOUT_MS`
- **Default:** `3000`
- **CLI flag:** not settable via CLI (config file or environment only)

### `buckets` 🔒

JSON array of explicit bucket origins. Supply any credentials through a Secret when using watched configuration.

- **Environment variable:** `TALON_WORKER_BUCKETS`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `credentials_source`

Origin credential source: aksk, iam, or broker.

- **Environment variable:** `TALON_ORIGIN_CREDENTIALS_SOURCE`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)

### `gcs_access_key_id` 🔒

GCS HMAC access key identifier.

- **Environment variable:** `TALON_WORKER_GCS_ACCESS_KEY_ID`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `gcs_secret_access_key` 🔒

GCS HMAC secret access key.

- **Environment variable:** `TALON_WORKER_GCS_SECRET_ACCESS_KEY`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `azure_shared_key` 🔒

Base64 Azure Storage Shared Key.

- **Environment variable:** `TALON_WORKER_AZURE_SHARED_KEY`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `credential_broker_url` 🔒

Credential exchange URL for a legacy origin or explicit bucket.

- **Environment variable:** `TALON_CREDENTIAL_BROKER_URL`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

### `credential_broker_request` 🔒

JSON credential exchange request for a legacy origin or explicit bucket.

- **Environment variable:** `TALON_CREDENTIAL_BROKER_REQUEST`
- **Default:** none
- **CLI flag:** not settable via CLI (config file or environment only)
- **Secret:** read only from the environment; never written to a config file or logged

## FUSE client

### `mountpoint`

Directory to mount the Talon filesystem at.

- **Environment variable:** `TALON_FUSE_MOUNTPOINT`
- **Default:** `/mnt/talon`
- **CLI flag:** `--mountpoint`

### `coordinator`

Coordinator address for placement and membership.

- **Environment variable:** `TALON_FUSE_COORDINATOR`
- **Default:** `127.0.0.1:7000`
- **CLI flag:** `--coordinator`

### `namespace_prefix`

Backend namespace to enumerate (for example, `az/container`).

- **Environment variable:** `TALON_FUSE_NAMESPACE_PREFIX`
- **Default:** none
- **CLI flag:** `--namespace-prefix`

### `block_size`

Logical block size (bytes); must match the cluster.

- **Environment variable:** `TALON_FUSE_BLOCK_SIZE`
- **Default:** `268435456`
- **CLI flag:** `--block-size`

### `placement_ttl_ms`

Placement-cache entry TTL (ms).

- **Environment variable:** `TALON_FUSE_PLACEMENT_TTL_MS`
- **Default:** `5000`
- **CLI flag:** not settable via CLI (config file or environment only)

### `readahead_blocks`

Client-side readahead depth in blocks.

- **Environment variable:** `TALON_FUSE_READAHEAD_BLOCKS`
- **Default:** `4`
- **CLI flag:** not settable via CLI (config file or environment only)

