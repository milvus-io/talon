# Zone-aware cache reads

Gateway, FUSE, Coordinator-backed CLI reads and loads, and SDKs support
zone-local placement. See the [multi-AZ runbook](kubernetes-multi-az.zh-CN.md).

## Configuration and discovery

| Variable | Default | Applies to | Meaning |
|---|---|---|---|
| `TALON_COORDINATOR_ZONE_AFFINITY` | `false` | Coordinator | Advertise strict affinity and infer the client's zone from Kubernetes topology. Helm enables it with `multiAz.enabled=true`. |
| `TALON_ZONE` | unset | Worker, Gateway, FUSE, Coordinator-backed CLI, SDKs | Explicit zone, matching persistent membership exactly. |
| `TALON_NODE_NAME` | unset | Worker, Gateway, FUSE, Coordinator-backed CLI, SDKs | Read the Node's `topology.kubernetes.io/zone` label. Requires Downward API injection and `get nodes` RBAC. Optional fallback for readers. |
| `TALON_ZONE_AFFINITY` | unset | Gateway, FUSE, Coordinator-backed CLI, SDKs | Override the Coordinator affinity setting, including with `false`. |

Reader zone precedence is explicit zone, Coordinator hint, then optional
legacy Node lookup. Explicit affinity overrides the Coordinator's setting and
defaults to global placement if neither supplies a value. Rust and Java
`ZoneOptions` replace environment settings and skip both automatic zone sources.
With explicit affinity enabled, an absent zone leaves no Worker candidates.

The Coordinator maps the TCP peer's Pod IP to its Node's zone using cluster-wide
`get/list/watch` on Pods and Nodes. Use an explicit zone when SNAT, a terminating
proxy or host networking obscures the Pod IP. Unavailable topology can leave
the hint empty while affinity stays enabled. Inference assumes Pod IPs are never
reused across AZs. Verify that Pod IP allocation is AZ-scoped, for example with
[same-AZ subnets on EKS Linux nodes using Amazon VPC CNI subnet discovery](https://docs.aws.amazon.com/eks/latest/userguide/cni-subnet-selection.html).
Set `TALON_ZONE` explicitly on readers if your CNI allows cross-AZ Pod IP reuse.

For optional legacy lookup, inject `spec.nodeName` as `TALON_NODE_NAME` and
mount the reader's ServiceAccount token and CA. Grant `get nodes` via Helm
`multiAz.clientServiceAccounts` or the raw node-zone ClusterRoleBinding.

Workers use the explicit zone or their own Node lookup before registration.

## Placement and failure contract

| Affinity | Local zone / membership | READ | LOAD / BatchLoad |
|---|---|---|---|
| off | any | Global placement | Global primary |
| on | known local members | Same-zone candidates only; local failure remains a failure | Same-zone primary only |
| on | unknown zone or no local members | Fail closed | Fail closed |

Placement includes retained offline/conflicting logical members. Availability
changes do not rehash ownership, so local failure cannot silently choose a global
primary. Affinity filters logical membership before ranking; it does not filter
to only healthy endpoints. Retirement/zone edits change topology; recovery of
an existing member restores its endpoint without changing placement.

Existing readers can use a newly serving local Worker after discovery refresh.

Rust's shared reader retains its existing candidate retry classification within
the selected zone: transport/protocol and nonterminal worker failures can try
the next local candidate, up to `replicas_k`. Java attempts one local primary.
Both preserve terminal version mismatch, not found, invalid request, origin
failure and rate limiting errors. No zone-affine read can select a nonlocal
candidate, including when the local candidate list is empty or exhausted.

No background cross-zone replication is promised. Each zone warms independently
through normal read-through, and must have capacity for its own working set.
Origin access and any caller-level fallback are separate policies; network paths
and cloud charges depend on the provider and endpoints.

## Two network hops and observability

A Gateway sidecar makes the consumer-to-Gateway hop loopback. The affinity policy
controls Gateway-to-Worker traffic. A centralized Gateway Service introduces a
separate routing policy: Kubernetes topology hints / traffic distribution are
preferences and can route outside the zone. They do not enforce the strict
contract above. Use a sidecar or an explicitly zone-scoped Service and endpoints
when the first hop must also remain local.

Gateway records served Worker reads in
`talon_gateway_zone_reads_total{zone_match="same|cross|unknown"}` and
`talon_gateway_zone_read_bytes_total{zone_match="same|cross|unknown"}`.
FUSE and SDKs currently do not export these Gateway counters.

These metrics do not measure consumer-to-Gateway traffic, failed attempts, or
origin transfers. Validate those paths with endpoint-to-node/zone mapping and
network telemetry. Zero cross-zone bytes without successful requests is not an
acceptance result.

## Upgrade and rollback

Upgrade every Coordinator before switching Workers or readers from v0.4.0.
Automatic hints require schema-7 membership. See
[rolling upgrades](../how-to/rolling-upgrade.md).

Before enabling zone discovery on an existing Worker, inspect its retained zone.
Migrate zone-less/mismatched records using the runbook's fenced, revision-checked
registry update. Preserve IDs, PVCs, retirement markers and unrelated members.
Then enable Coordinator affinity or configure it explicitly on readers.

Turning affinity off restores global placement and permits cross-zone traffic;
it is not a cost-preserving rollback. For strict-zone requirements, keep
affinity enabled and restore local capacity or roll back to a compatible binary.
