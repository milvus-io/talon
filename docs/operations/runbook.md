# Talon operator runbook

Operating the Talon management plane: coordinators running active-active behind
one Service, with a strongly consistent shared-state backend (Kubernetes or
etcd). This document covers deployment, configuration, upgrades, and
alert-driven troubleshooting.

See also: [security.md](security.md) (auth/TLS/hardening),
[`deploy/kubernetes/`](../../deploy/kubernetes/) (manifests), and
[`deploy/observability/`](../../deploy/observability/) (Prometheus rules +
Grafana).

---

## 1. Quick starts

### Development (memory backend)

Single process, no shared state. **Not for HA** — the memory backend fails
validation when `ha_enabled` or `coordinator_replicas > 1`.

```sh
cargo run -p talon-coordinator -- --admin-listen 127.0.0.1:8000
# API:  http://127.0.0.1:8000/api/v1/cluster
# UI:   http://127.0.0.1:8000/ui
```

### Kubernetes HA (Lease backend)

Three coordinators using Kubernetes `Lease` objects as shared state; no external
datastore.

```sh
kubectl create namespace talon
kubectl apply -n talon \
  -f deploy/kubernetes/rbac.yaml \
  -f deploy/kubernetes/service.yaml \
  -f deploy/kubernetes/coordinator-kubernetes.yaml
```

### External etcd HA

Three coordinators backed by an existing etcd cluster. Create the credentials
Secret out-of-band (see `deploy/kubernetes/etcd-secret.example.yaml`), then:

```sh
kubectl apply -n talon \
  -f deploy/kubernetes/service.yaml \
  -f deploy/kubernetes/coordinator-etcd.yaml
```

---

## 2. Backend decision

Three backends, compared across the aspects that matter for an operator.

### Memory (development / test only)

- **Use case:** dev/test only.
- **Consistency:** single process.
- **HA supported:** no.
- **Credentials:** none.
- **Liveness authority:** in-process.
- **Failure mode:** process death = total loss.
- **Migration:** move to Kubernetes or etcd by redeploying with a new backend.

### Kubernetes Lease

- **Use case:** Kubernetes-native clusters.
- **Consistency:** linearizable (API server).
- **HA supported:** yes.
- **Operational owner:** your Kubernetes control plane.
- **Credentials:** pod ServiceAccount token.
- **Liveness authority:** Lease `renewTime` + TTL.
- **Failure mode:** API-server outage → coordinators retain recent membership for at most
  `unhealthy_after_ms`, then fail closed.
- **Migration:** ↔ etcd requires a drain + redeploy (records are rebuildable).

### External etcd

- **Use case:** non-Kubernetes deployments or shared etcd fleets.
- **Consistency:** linearizable (etcd).
- **HA supported:** yes.
- **Operational owner:** your etcd operators.
- **Credentials:** Secret (user/pass and/or mTLS).
- **Liveness authority:** etcd lease TTL.
- **Failure mode:** etcd outage → coordinators retain recent membership for at most
  `unhealthy_after_ms`, then fail closed.
- **Migration:** ↔ Kubernetes requires a drain + redeploy (records are rebuildable).

Records in the shared store are **ephemeral and rebuildable** from live process
heartbeats, so switching backends is a redeploy, not a data migration: drain the
old deployment, apply the new backend's Deployment, and workers re-register
within one heartbeat interval.

---

## 3. Configuration reference

Every setting is resolved from four layers, highest precedence first: **CLI
flag** > **environment variable** > **config file (TOML)** > **default**.
Backend-specific blocks (`[etcd]`, `[kubernetes]`) come from the TOML file or
environment variables, not from CLI flags.

The generated [configuration reference](../reference/configuration.md) lists
Coordinator, Worker, and FUSE environment settings, startup switches, and binary
defaults. See the [Gateway guide](object-store-gateway.md) for its settings and
[Chart values](../../deploy/helm/talon/values.yaml) for Helm deployment defaults.

**Validation** requires `heartbeat_interval < unhealthy_after < lease_ttl` and a
non-zero request timeout; the memory backend is rejected under HA. Secrets
(auth token, etcd password/keys) are never logged, returned by the API, or
exported in metrics.

### Backend-specific configuration

Selecting `etcd` or `kubernetes` requires a matching configuration block. The
block is provided as a TOML table under `--config`, or, for the fields in the
[configuration reference](../reference/configuration.md), by environment
variable (env wins over the file). Binaries must be built with the matching
feature (`--features etcd` / `--features kubernetes`); selecting a backend whose
feature is absent fails fast at startup with an actionable error.

**etcd** example:

```toml
state_backend = "etcd"
ha_enabled = true
coordinator_replicas = 3
[etcd]
endpoints = ["https://etcd-0:2379", "https://etcd-1:2379"]
prefix = "/talon"
[etcd.tls]
ca_cert_path = "/etc/talon/etcd/ca.crt"
client_cert_path = "/etc/talon/etcd/client.crt"
client_key_path = "/etc/talon/etcd/client.key"
```

**Kubernetes** example:

```toml
state_backend = "kubernetes"
cluster_id = "talon"
ha_enabled = true
coordinator_replicas = 3
[kubernetes]
namespace = "talon"
```

The shipped Deployments in `deploy/kubernetes/` set these env vars from a
Secret; see §1.

### Derived deadlines

- **Worker/coordinator removal**: a crashed node's record disappears at most
  `lease_ttl_ms` after its last accepted heartbeat.
- **Unhealthy marking**: a node shows `unhealthy` after `unhealthy_after_ms`
  of silence, before removal.
- **Worker control failure grace**: after a detected control failure, readiness
  can survive until three heartbeat intervals after the last accepted status
  heartbeat (capped at 15s). Registration and retries do not renew this bound;
  initial registration failure has no grace. Readiness checks enforce expiration
  without waiting for another heartbeat attempt.
- **Failover interruption bound**: a client's request that hits a failing
  coordinator retries another via the load-balanced Service; placement stays
  correct because every coordinator derives the same deterministic version from
  the same membership.

---

## 4. Upgrades, rollback, and protocol compatibility

- **Rolling upgrade**: the Deployments use `maxUnavailable: 0`, `maxSurge: 1`,
  and a PDB (`minAvailable: 2`), so quorum is preserved. SIGINT triggers each
  coordinator's graceful lease release, so peers see it leave promptly instead
  of waiting out the TTL.
- **Placement version compatibility**: the placement version is an opaque
  equality token (a content hash of the healthy worker set). During a mixed
  version window a client sees at worst one extra placement refresh, never a
  stale pin — the transition is wire-compatible (ADR 0001 §7).
- **Node status schema**: the heartbeat carries a `schema_version`; the store
  rejects records from an unsupported schema. Roll forward one minor version at
  a time.
- **Rollback**: redeploy the prior image. Because shared state is rebuildable,
  no state restore is required; records from the newer version expire and are
  replaced by the rolled-back processes' heartbeats within one lease TTL.

---

## 5. Alert runbooks

Each section matches a `runbook_url` anchor from
`deploy/observability/prometheus/talon.alerts.yml`.

### coordinator-quorum-lost

**Alert:** `TalonCoordinatorQuorumLost` (critical) — zero coordinators report
ready for >1m. The control plane is down cluster-wide.

1. Check pods: `kubectl get pods -n talon -l app.kubernetes.io/component=coordinator`.
2. If all pods are `CrashLoopBackOff` or `Pending`, inspect
   `kubectl describe`/`logs` — common causes are an unreachable state backend
   (see *state-store-errors*) or bad config (validation failure at startup).
3. If pods are `Running` but not ready, the backend is unreachable: readiness
   reflects shared-state health and the coordinators are failing closed. Fix the
   backend, do not delete pods.
4. Recovery: readiness returns within one `request_timeout` of backend recovery.

### coordinator-scrape-missing

**Alert:** `TalonCoordinatorScrapeMissing` (warning) — Prometheus cannot scrape a
coordinator for >2m (`up == 0`). This is scrape absence, **not** stale data.

1. Confirm the pod is alive: `kubectl get pod -n talon <name>`.
2. Check the admin port and NetworkPolicy between Prometheus and port 8000.
3. If the pod is gone, the Deployment will reschedule it; verify capacity.

### worker-scrape-missing

**Alert:** `TalonWorkerScrapeMissing` (warning) — a worker endpoint is
unscrapeable for >2m. Its cached blocks are unreachable via that endpoint.

1. Check the worker process/pod and its network path to Prometheus.
2. If the worker is truly down, its coordinator record expires at `lease_ttl`
   and placement rebalances automatically.

### state-store-errors

**Alert:** `TalonStateStoreErrors` (critical) — coordinators are failing shared
state-store operations. A recent reconciled membership remains usable for at
most `unhealthy_after_ms`; authoritative reads then fail closed.

1. **etcd**: check etcd health/quorum, TLS/cert expiry, and auth. Verify the
   `talon-etcd` Secret endpoints/credentials.
2. **Kubernetes**: check API-server availability and that the Lease RBAC is
   applied (`kubectl auth can-i --as=system:serviceaccount:talon:talon-coordinator update leases -n talon`).
3. Coordinators recover automatically once the backend is healthy; readiness and
   membership resume on the next successful reconciliation. A health probe alone
   does not promote stale membership.

### cluster-view-stale

**Alert:** `TalonClusterViewStale` (warning) — the freshest snapshot across ready
coordinators is >60s old while scrapes succeed. A watch may be wedged or the
backend severely lagged.

1. Distinguish from *coordinator-scrape-missing*: here the process is scraped
   fine but its data is old.
2. Check backend latency (etcd `wal_fsync`/compaction, API-server latency).
3. If a single coordinator is stale, restarting it forces a fresh relist;
   prefer fixing the backend if all coordinators are stale.

### worker-capacity-pressure

**Alert:** `TalonWorkerCapacityPressure` (warning) — a worker is >90% of
configured cache capacity for >10m. Eviction pressure is high; hit rate may
degrade.

1. Confirm on the fleet/node view (`/ui#/nodes`) or `GET /api/v1/nodes`.
2. Add worker capacity or scale out workers to spread the working set.
3. Sustained pressure across the fleet indicates the working set exceeds total
   cache; plan capacity.

### backend-fetch-errors

**Alert:** `TalonBackendFetchErrors` (warning) — >5% of worker object-store
fetches fail for >5m. This erodes the cache.

1. Check the object store (S3/GCS/Azure) health, throttling, and credentials.
2. Verify ranged-GET support and `Content-Range` validation (mis-configured
   proxies can return wrong bytes).
3. Correlate with a specific backend/bucket via worker logs.

### cache-hit-rate-low

**Alert:** `TalonCacheHitRateLow` (warning) — cluster hit rate <50% for >15m
under real traffic.

1. Expected transiently after a cold start or a fleet rebalance; confirm it is
   sustained.
2. Otherwise investigate capacity/eviction churn (see *worker-capacity-pressure*)
   or a workload whose working set exceeds cache.

### worker-high-error-ratio

**Alert:** `TalonWorkerHighErrorRatio` (warning) — a worker returns errors for
>5% of requests for >5m.

1. Inspect the worker's logs and its node detail (`/api/v1/nodes/{id}`).
2. Correlate with *backend-fetch-errors* (upstream) vs. local faults (disk,
   memory pressure).
3. If a single worker is faulty, drain/restart it; placement rebalances.

---

### page-access-checkpoint-lag

`TalonPageAccessCheckpointLag` warns after two minutes of either overdue dirty
records or pending work without durable progress for three checkpoint intervals.
Before the first successful checkpoint, the second condition uses Worker uptime.
A restart can recover older access times and cause early eviction and extra origin reads.

1. Check checkpoint error logs and
   `talon_worker_page_access_checkpoint_errors_total` alongside dirty age and
   the last successful checkpoint timestamp. Check
   `talon_worker_page_access_pending_deletions` and
   `talon_worker_page_access_pending_rebuild_shards` for work without dirty pages.
2. Check free disk space, inodes, cache-root permissions, and file/directory
   sync latency. Restore filesystem access so scheduled checkpoints can retry.
3. Confirm dirty age falls and the checkpoint timestamp advances after recovery.
   Avoid using repeated restarts to resolve a persistent storage failure.

### page-gc-scan-lag

**Alert:** `TalonPageGcScanLag` (warning) — the latest complete page GC scan
takes more than 10% of the configured TTI for >2m.

1. Compare `talon_worker_page_gc_scan_seconds` with page count, invocation latency,
   disk latency, and deletion errors.
2. Page GC completes each pass across bounded scheduler slices. Review `page_gc_io_concurrency`,
   `background_io_concurrency`, and `background_delete_max_per_sec` against
   foreground request latency and available I/O capacity. `page_gc_interval_minutes`
   controls the delay between complete passes. File cleanup completes its own
   passes and uses the independent `file_cleanup_interval_hours`.
3. Confirm subsequent scans complete faster. TTI determines eviction eligibility;
   it does not promise physical space release at a fixed deadline.

### page-gc-delete-failures

**Alert:** `TalonPageGcDeleteFailures` (warning) — page unlink failures persist
or the observed retry count increases for >5m.

1. Inspect logged page paths and filesystem errors; check directory permissions,
   read-only mounts, and storage health.
2. Restore the ability to unlink files. Failed unlinks retain resident byte
   accounting and are retried automatically.
3. Verify the error rate stops increasing and retry counts drain after complete
   scans. Open file descriptors can delay physical space release after unlink.

### page-cleanup-failures

**Alert:** `TalonPageCleanupFailures` (warning) — disk cleanup errors recur or
the latest completed scan reports unresolved paths for >5m, even with TTI off.

1. Inspect paths in cleanup warnings and check cache-root permissions, mount
   state, and filesystem health.
2. Restore filesystem access; later disk passes rediscover failed temporary
   files and metadata-only directories without relying on in-memory retries.
3. Confirm `talon_worker_page_cleanup_errors_total` stops increasing and
   `talon_worker_page_cleanup_pending` clears after a complete scan. Unknown
   files and symlinks are intentionally retained; identify their owner before
   any manual intervention, and do not recursively delete live page directories.

### page-cleanup-scan-stalled

**Alert:** `TalonPageCleanupScanStalled` (warning) — no disk cleanup pass has
completed for 15 minutes, or none completed after 15 minutes of worker uptime,
and this condition persists for >5m.

1. Check whether `talon_worker_page_cleanup_scanned_total` is advancing and
   inspect filesystem latency, cleanup errors, and long-running mutations.
2. Review the shared scan/delete budgets and I/O concurrency settings. A large
   cache root can require many background batches; compare its measured full
   scan time with the alert threshold before increasing that threshold.
3. Verify `talon_worker_page_cleanup_scan_timestamp_seconds` advances. Cleanup
   runs even when TTI or paged reads are disabled, so disabling TTI alone does
   not explain a stalled disk scan.

See [page TTI](../explanation/page-tti.md) for checkpoint recovery, cleanup
ownership and performance limits.

---

## 6. Backup and restore

The shared store holds only ephemeral, rebuildable node records — **there is no
Talon state to back up**. The durable source of truth is the object store; the
worker caches are reconstructable. Back up etcd per your etcd operations for its
*own* recovery, but a full Talon management-plane loss recovers by redeploying:
coordinators and workers re-register within one heartbeat interval.

---

## 7. Health, readiness, and metrics endpoints

| Endpoint | Auth | Meaning |
|----------|------|---------|
| `GET /healthz` | public | process liveness (200 unless shutting down) |
| `GET /readyz` | public | recent reconciled membership remains usable within its failure grace; otherwise 503 |
| `GET /metrics` | public | Prometheus exposition |
| `GET /api/v1/*` | protected | versioned management API (see #82) |
| `/ui` | protected | management console |

"Protected" requires the bearer token when `TALON_COORDINATOR_AUTH_TOKEN` is set;
see [security.md](security.md).

### Coordinator worker-proxy limits

`StatObject` and `ListObjects` share a limit of 64 active worker exchanges per
coordinator. Waiting for capacity consumes the existing request deadline. The
proxy retains at most 64 idle connections across all workers and discards
connections idle for 20 seconds before reuse. Membership reconciliation removes
idle sockets for departed workers. A failed exchange on a reused socket gets
one fresh-connection attempt within the same deadline; an explicit worker
rejection follows the existing next-worker fallback.
