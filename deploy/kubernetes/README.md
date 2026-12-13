# Talon HA deployment (Kubernetes)

Production manifests for running Talon coordinators **active-active** — three
stateless replicas behind one Service, with a user-selected shared-state
backend. Pick **exactly one** coordinator Deployment (Kubernetes Lease *or*
external etcd); deploying both is a misconfiguration.

The object-store gateway has loopback-only sidecar templates for
[S3](gateway-s3-sidecar.yaml) and [Azure Blob](gateway-azure-sidecar.yaml).
They use loopback-only development listeners and intentionally have no Service.
The application owns the sidecar Deployment. Use the Coordinator Service's
full DNS name for applications in other namespaces.

## Files

| File | Purpose |
|------|---------|
| `service.yaml` | ClusterIP Service + PodDisruptionBudget (`minAvailable: 2`). Apply for either backend. |
| `coordinator-kubernetes.yaml` | Coordinator Deployment using the Kubernetes Lease backend (no external creds). |
| `coordinator-etcd.yaml` | Coordinator Deployment using an external etcd backend (Secret-mounted creds/TLS). |
| `worker.yaml` | Worker StatefulSet, governing Service and ServiceAccount. Shared by both coordinator backends. |
| `worker-secret.example.yaml` | Template Secret for the worker's object-store (Azure account/SAS) credentials. |
| `rbac.yaml` | Namespaced Lease and membership ConfigMap RBAC. **Kubernetes backend only.** |
| `node-zone-rbac.yaml` | Worker Node zone lookup for persistent membership. **Either backend.** |
| `coordinator-topology-rbac.yaml` | Optional Coordinator Pod and Node topology role for multi-AZ client discovery. Apply with one backend binding. |
| `coordinator-topology-binding-kubernetes.yaml` | Topology binding for the Kubernetes Lease Coordinator. |
| `coordinator-topology-binding-etcd.yaml` | Topology binding for the external etcd Coordinator. |
| `etcd-secret.example.yaml` | Template Secret for etcd endpoints/credentials/TLS and the optional management token. **etcd backend only.** |
| `servicemonitor.yaml` | Prometheus Operator ServiceMonitor (or use the pod scrape annotations). |
| `gateway-s3-sidecar.yaml` | Loopback-only S3 gateway sidecar template. |
| `gateway-azure-sidecar.yaml` | Loopback-only Azure Blob gateway sidecar template. |

## Quick start — Kubernetes Lease backend

```sh
kubectl create namespace talon
kubectl apply -n talon -f rbac.yaml -f service.yaml -f coordinator-kubernetes.yaml
```

The pods authenticate to the API server with their mounted ServiceAccount token
and write one Lease per node. No external datastore is required.

## Workers

Cache nodes register with the coordinator Service and serve object ranges. Apply
`worker.yaml` alongside whichever coordinator you chose, after creating the
object-store Secret (never commit it) — see `worker-secret.example.yaml`:

```sh
kubectl create secret generic talon-worker-backend -n talon \
  --from-literal=azure-account="$ACCOUNT" --from-literal=azure-sas="$SAS"
kubectl apply -n talon -f node-zone-rbac.yaml -f worker.yaml
```

Workers use `kubectl scale statefulset/talon-worker --replicas=N` and retained
per-ordinal PVCs. Scaling down keeps logical members offline until explicit
retirement. Provision the `talon-local` class/PVs or adapt the storage class.

## Quick start — external etcd backend

```sh
kubectl create namespace talon
# Create the real Secret (never commit it) — see etcd-secret.example.yaml:
kubectl create secret generic talon-etcd -n talon \
  --from-literal=endpoints=https://etcd-0:2379,https://etcd-1:2379 \
  --from-literal=username=talon --from-literal=password="$PW" \
  --from-file=ca.crt --from-file=client.crt --from-file=client.key
kubectl apply -n talon -f service.yaml -f coordinator-etcd.yaml
```

## HA properties

- **Replicas & quorum**: 3 replicas; `RollingUpdate` with `maxUnavailable: 0`,
  `maxSurge: 1`; a PDB keeping `minAvailable: 2`; topology spread + pod
  anti-affinity across nodes, plus zone topology spread.
- **Probes**: startup (slow cold starts), liveness (process up), readiness
  (shared-state reachable — a backend outage pulls the pod from the Service and
  fails closed without killing it).
- **Graceful termination**: `terminationGracePeriodSeconds: 30`; SIGINT triggers
  the coordinator's lease release + drain so peers see it leave promptly.
- **Security**: `runAsNonRoot`, seccomp `RuntimeDefault`; management auth token
  and etcd credentials come from Secrets and are never logged.

## Backend selection

Each Deployment pins `TALON_COORDINATOR_STATE_BACKEND` (`kubernetes` or `etcd`)
and `TALON_COORDINATOR_HA_ENABLED=true`. The memory backend fails validation
when HA is requested, so it can never be used for a multi-replica deployment.

## Metrics

Both Deployments carry `prometheus.io/scrape` pod annotations (port 8000,
`/metrics`). With the Prometheus Operator, apply `servicemonitor.yaml` instead.
The recording rules, alerts, and Grafana dashboard live in
`../observability/`.

## CI validation

The `talon-observability` crate embeds these manifests and validates them in the
standard `cargo test` job (no cluster needed): every document parses, both
coordinator Deployments run ≥3 replicas with all three probes and a quorum-safe
rollout, exactly one backend is selected per Deployment, the RBAC is a
namespaced Lease/ConfigMap Role with separate read-only topology grants, etcd credentials are
`secretKeyRef`s (never inline), and the example Secret contains only
placeholders. The worker StatefulSet is validated too: it runs non-root with all
three probes and takes its object-store credentials from a Secret, never inline.

## Persistent Worker upgrade

Workers use a StatefulSet with retained per-ordinal PVCs. Provision the
`talon-local` class and one PV per slot (adapt `worker-local-pv.example.yaml`),
or select your existing persistent class. Migrating an old Deployment requires
explicit volume preservation and rebinding; follow the
[rolling-upgrade runbook](../../docs/how-to/rolling-upgrade.md).

Raw manifests spread Pods across labeled zones. For an allowlist or minimum
domain count, see the [Helm chart](../helm/talon/README.md#multi-az-deployments).

## Multi-AZ client discovery

Select a tested schema-7 image and finish rolling all Coordinator replicas
before upgrading Workers or clients from v0.3.1. See
[rolling upgrades](../../docs/how-to/rolling-upgrade.md).

Set `backend` to match the selected Coordinator Deployment and apply its topology grant.

```sh
backend=kubernetes  # Use etcd for coordinator-etcd.yaml.
kubectl apply -f coordinator-topology-rbac.yaml -f "coordinator-topology-binding-${backend}.yaml"
```

Then enable `TALON_COORDINATOR_ZONE_AFFINITY=true` in that Deployment.
The binding variants share a name. When migrating from the two-account binding
or switching backends, apply the selected binding to replace the existing
subject list with the selected Coordinator ServiceAccount.

See [zone affinity](../../docs/operations/zone-affinity.md) for permissions,
network requirements, reader overrides and legacy lookup.

### Worker configuration

`worker.yaml` includes `talon-worker-config`, projected as a directory into every
Worker. Ordinary startup settings and hot tuning share `worker.toml`; credentials
remain in the backend Secret, and Pod identity comes from the Downward API.
Kubelet propagation plus polling applies hot fields without restarting Pods.
Other changes require an explicit restart and appear in `pending_restart_fields`. Inspect `GET /api/v1/config` on each Worker admin port
for the applied SHA-256 and errors. See
[Worker dynamic configuration](../../docs/reference/worker-dynamic-config.md).
