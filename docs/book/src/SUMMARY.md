# Summary

[Introduction](./introduction.md)

# Use cases

- [Overview](./use-cases/overview.md)
- [Model training](./use-cases/training.md)
- [Checkpointing](./use-cases/checkpointing.md)
- [Notebooks and data sharing](./use-cases/notebooks.md)
- [Cross-cloud and remote data](./use-cases/cross-cloud.md)
- [Analytics and shuffle](./use-cases/analytics.md)
- [Colocated and sidecar deployment](./use-cases/colocated.md)

# Installation

- [Docker](./installation/docker.md)
- [Kubernetes](./installation/kubernetes.md)
- [From source](./installation/source.md)

# Tutorials

- [Getting started](./tutorials/getting-started.md)

# How-to guides

- [Operator runbook](./operations/runbook.md)
- [Rolling upgrades](./operations/rolling-upgrade.md)
- [Cloud backends (S3/GCS/Azure)](./operations/cloud-backends.md)
- [Zone-aware cache reads](./operations/zone-affinity.md)
- [Kubernetes 多 AZ 部署](./operations/kubernetes-multi-az.zh-CN.md)
- [Security hardening](./operations/security.md)
- [Latency lab](./testing/latency-lab.md)
- [Continuous fuzzing & soak testing](./testing/continuous-fuzzing.md)
- [Object-store gateway deployment](./operations/object-store-gateway.md)

# Client SDKs

- [Overview](./clients/overview.md)
- [Python client](./clients/python.md)
- [Java client](./clients/java.md)
- [C client](./clients/c.md)

# Reference

- [Configuration reference](./reference/configuration.md)
- [Namespace cache isolation](./reference/namespace-cache-isolation.md)
- [Object namespace authorization policy](./reference/namespace-policy.md)
- [REST API reference](./reference/rest-api.md)
- [Wire protocol reference](./reference/wire-protocol.md)
- [Object-store gateway compatibility](./reference/object-store-gateway-compatibility.md)
- [Object-store gateway benchmarks](./reference/object-store-gateway-benchmarks.md)

# Explanation

- [Design (v1)](./explanation/design.md)
- [Page TTI](./explanation/page-tti.md)
- [Packed small-object cache](./explanation/small-object-store.md)
- [Retained membership and rolling upgrades](./explanation/worker-rolling-upgrade.md)
- [Background maintenance and eviction](./explanation/async-eviction.md)
- [Data-plane runtime: choosing io_uring](./explanation/data-plane-runtime.md)
- [Eventual global namespace rate limits](./explanation/eventual-global-namespace-rate-limits.md)
- [Real-time namespace traffic observability](./explanation/namespace-traffic-observability.md)
- [ADR 0001: Management-plane HA](./explanation/adr-0001-management-plane-ha.md)
- [ADR 0002: Write-cache durability](./explanation/adr-0002-write-cache-durability.md)
- [ADR 0003: Optional metadata store](./explanation/adr-0003-optional-metadata-store.md)
- [ADR 0004: Control-plane workload identity](./explanation/adr-0004-control-plane-workload-identity.md)
- [ADR 0005: Object-store-compatible gateways](./explanation/adr-0005-object-store-compatible-gateways.md)
- [ADR 0006: Zone-aware cache reads](./explanation/adr-0006-zone-aware-cache-reads.md)

# Contributing

- [Contributing guide](./contributing/contributing.md)
- [Benchmarks and measured ceilings](./contributing/benchmarks.md)
