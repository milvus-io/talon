# Talon Helm chart

Deploys the Talon distributed object-store cache: active-active coordinators and
horizontally scalable cache workers. This chart parameterizes the raw manifests
under `deploy/kubernetes/`.

## Install

```sh
helm install talon deploy/helm/talon -n talon --create-namespace
```

The default backend is `kubernetes` (Lease-based HA, no external datastore). The
chart never contains credentials — create the required Secrets out-of-band.

### Backends

| `coordinator.backend` | HA | Extra setup |
|-----------------------|----|-------------|
| `memory` | no (single replica) | none — dev/demo only |
| `kubernetes` (default) | yes | none; the chart adds a namespaced Lease Role/RoleBinding |
| `etcd` | yes | create the etcd Secret first (see `deploy/kubernetes/etcd-secret.example.yaml`) |

```sh
# etcd backend
kubectl create secret generic talon-etcd -n talon \
  --from-literal=endpoints=https://etcd-0:2379 \
  --from-literal=username=talon --from-literal=password="$PW" \
  --from-file=ca.crt --from-file=client.crt --from-file=client.key
helm install talon deploy/helm/talon -n talon --set coordinator.backend=etcd
```

### Workers

Workers are enabled by default and need object-store credentials from a Secret:

```sh
kubectl create secret generic talon-worker-backend -n talon \
  --from-literal=azure-account="$ACCOUNT" --from-literal=azure-sas="$SAS"
```

Workers use a StatefulSet with retained PVCs by default. Set
`worker.persistence.storageClass` for your local/persistent storage class.
Disabling persistence is for disposable development. Disable workers entirely
with `worker.enabled=false`.

Chart 0.2 changes workload kind and requires explicit migration from the old
Deployment and ephemeral claims. Follow the [rolling-upgrade runbook](../../../docs/how-to/rolling-upgrade.md)
before upgrading an existing release.
Use `worker.rollingUpdate.partition` to advance one canary ordinal at a time.

## Key values

| Key | Default | Purpose |
|-----|---------|---------|
| `coordinator.backend` | `kubernetes` | State backend: `memory`/`kubernetes`/`etcd` |
| `coordinator.replicas` | `3` | Coordinator replicas (forced to 1 for `memory`) |
| `worker.enabled` | `true` | Deploy cache workers |
| `worker.replicas` | `3` | Worker replicas |
| `worker.topologySpreadWhenUnsatisfiable` | `ScheduleAnyway` | Worker hostname spread policy |
| `worker.blockSizeBytes` | `268435456` | Cache block size in bytes |
| `worker.capacityBytes` | `8589934592` | Per-worker cache capacity |
| `worker.l1CapacityBytes` | `0` | L1 DRAM capacity; zero disables L1 |
| `worker.l1PageSizeBytes` | `262144` | Fixed L1 DRAM page size |
| `image.registry` / `image.tag` | `ghcr.io/milvus-io` / chart appVersion | Image source |
| `serviceMonitor.enabled` | `false` | Prometheus Operator ServiceMonitor |

See `values.yaml` for the full list.

## Validation

`helm lint` and `helm template` (all three backends) run in CI. The chart
rejects invalid configurations at render time — an unknown backend, or the
`memory` backend with more than one replica.

## Staged image upgrades

Helm shares `image.tag` across Coordinator and Worker and defaults to schema-6
`0.3.1`. Set `schema7_tag` to a tested schema-7 tag and use the release's values.
Keep the Worker replica count fixed and set the partition to that count to
hold existing Worker Pods on their current revision.

When upgrading an existing `multiAz.enabled=true` deployment, the chart adds
cluster-wide read-only Coordinator RBAC for Nodes and Pods. Schema-7
Coordinators advertise `zone_affinity=true`. Set `multiAz.strictSpread=true`
before upgrading to preserve the previous `DoNotSchedule` and `minDomains`
constraints.

```sh
worker_replicas=$(kubectl -n talon get statefulset talon-worker -o jsonpath='{.spec.replicas}')
helm upgrade talon deploy/helm/talon -n talon -f values-production.yaml \
  --set-string image.tag="$schema7_tag" --set worker.replicas="$worker_replicas" \
  --set worker.rollingUpdate.partition="$worker_replicas"
kubectl -n talon rollout status deployment/talon-coordinator
```

Once all Coordinator replicas are updated and ready, upgrade clients and lower
the Worker partition in either order. Use the same Helm values and image tag
when [lowering the partition one ordinal at a time](../../../docs/how-to/rolling-upgrade.md#replace-one-worker-at-a-time).

## Multi-AZ deployments

Set `multiAz.enabled=true` with the `kubernetes` or `etcd` backend and at least
one Coordinator. Set a tested schema-7 tag in the
[example values](values-multi-az.example.yaml) for automatic membership hints.

The default `ScheduleAnyway` policy prefers even zone spread and allows fewer
replicas than zones. An empty `multiAz.zones` leaves zone placement unrestricted;
a list restricts new Pods to those zones. `multiAz.strictSpread=true` uses
`DoNotSchedule` with `minDomains` and requires Kubernetes 1.30+, at least two
listed zones, and enough replicas for one per zone in each enabled workload.
Provision compatible storage and Workers in zones with local-read demand.

The chart enables Coordinator hints and grants Coordinators `get/list/watch`
on Pods and Nodes and Workers `get nodes`. Readers using hints need no topology
RBAC. Use `multiAz.clientServiceAccounts` to grant legacy reader Node lookup.
See [zone affinity](../../../docs/operations/zone-affinity.md) for the Pod IP
requirement, reader overrides and existing Worker membership migration.

## Worker configuration

`worker.dynamicConfig.config` supplies ordinary startup and hot settings. The chart
adds coordinator/listener/cache defaults from the existing Helm values and renders
the merged document into a mutable ConfigMap, mounted as
`/etc/talon/config/worker.toml` by default. Update namespace overrides through
Helm values or use `worker.dynamicConfig.existingConfigMap` for an external
ConfigMap with a `worker.toml` key. Hot fields apply without restart; other changes appear in `pending_restart_fields`.
File-only changes do not roll the Worker Pods.
Set `worker.dynamicConfig.enabled=false` to disable the mount and reload task.
Workers poll every five seconds after kubelet projects the update. Check each
Worker's `GET /api/v1/config` for the applied SHA-256 and any error. See
[Worker dynamic configuration](../../../docs/reference/worker-dynamic-config.md)
for startup fields, the hot whitelist, namespace semantics and restart status.
