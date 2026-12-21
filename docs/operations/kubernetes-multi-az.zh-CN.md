# Talon Kubernetes 多 AZ 部署交付手册

本手册面向 Kubernetes 部署团队，适用于包含本次 multi-AZ 改动的 Talon 镜像和 SDK。
目标是 Coordinator/Worker 跨 AZ 部署，业务读请求留在本 AZ，且故障时不跨 AZ 重试。
本文配置、源码单测和 Helm 渲染已经纳入验证；实际集群的调度、网络、存储和 AZ 故障演练仍须在交付环境执行。

## 1. 部署契约

推荐三个 AZ：每 AZ 一个 Coordinator、至少两个 Worker；业务使用同 Pod 的 Gateway
sidecar，或直接使用 SDK。Coordinator 之间共享 Kubernetes 或 etcd
状态后端。Kubernetes API / etcd 自身也必须具备跨 AZ 高可用能力。

| 配置 | 交付值 | 作用 |
|---|---|---|
| `TALON_COORDINATOR_ZONE_AFFINITY` | `true`，Helm `multiAz.enabled=true` 自动设置 | 向读端发布严格亲和性，并通过连接对端 Pod IP 和 Kubernetes 拓扑推断 zone |
| `TALON_ZONE_AFFINITY` | 客户端通常不设置 | 若显式设置 `true` 或 `false`，覆盖 Coordinator 的亲和性设置 |
| `TALON_ZONE` | Worker 与读端均可显式设置，须匹配实际 AZ | Worker 缺省时查询 Node，读端缺省时优先采用 Coordinator zone 提示 |

亲和性默认为关闭，按读端显式配置、Coordinator 设置的顺序解析。关闭时使用全局
placement。开启后仅使用本 AZ 成员，zone 未知或缺少本地成员时，READ 和 LOAD 均失败关闭。

自动推断要求 Pod IP 不会跨 AZ 复用。使用托管 Kubernetes 时，请核实 Pod IP 是否来自
按 AZ 隔离的子网或节点 CIDR 池。若 CNI 允许跨 AZ 复用，请为读端显式设置 `TALON_ZONE`。

LOAD/BatchLoad 使用本 AZ primary，不会改派到远端 owner。本地 AZ 故障时，严格模式会返回错误，其他 AZ 存活不代表请求可以成功。
同 AZ 的其他候选是否被尝试仍由客户端的候选数量及错误分类决定；多部署 Worker
不等于每个块都有多副本。缓存通过各 AZ 独立回源预热，没有跨 AZ 自动复制保证。
各 AZ 应分别预留工作集容量和回源带宽。

## 2. 部署前检查

1. Helm 默认镜像 `0.4.3` 已使用 schema 7；从 v0.4.0 升级时，须按分阶段方式先完成所有
   Coordinator 的升级，再以任意顺序升级 Worker 和读端。见
   [滚动升级手册](../how-to/rolling-upgrade.md) 与
   [Helm 分阶段升级](../../deploy/helm/talon/README.md#staged-image-upgrades)。
2. 使用 `kubernetes` 或 `etcd` 后端，并为需要本地读取的 AZ 准备带有
   `topology.kubernetes.io/zone` 标签的可调度节点及 Worker 存储。
3. 使用持久 PVC。每个 Worker 保存自己的 `worker_identity` 和缓存目录；不得共享
   同一目录启动多个 Worker。预先核对 StorageClass、PV 的 node affinity 和实际磁盘 AZ。
4. 准备后端凭据 Secret、管理 API token Secret、网络连通性及既有生产安全配置。
   Helm 不会创建对象存储账户、跨 AZ etcd 或业务 Gateway 的认证身份。
5. 已有集群必须先执行第 6 节迁移，不能直接通过开启 `multiAz` 给旧 Worker 改 zone。

```sh
kubectl get nodes -L topology.kubernetes.io/zone
kubectl get storageclass
kubectl -n talon get pvc
```

本地盘可以采用 [local PV 示例](../../deploy/kubernetes/worker-local-pv.example.yaml)：
`Retain` 回收策略、`WaitForFirstConsumer` 绑定和 PV node affinity。
每个 slot 准备独立 PV，容量至少覆盖 Worker 配置容量。若使用云盘，确认卷的 AZ
约束及首次绑定策略。不要把一个已有 AZ 的 PVC 挂载到另一个 AZ 来规避调度失败。

## 3. 新集群通过 Helm 部署

复制 [values-multi-az.example.yaml](../../deploy/helm/talon/values-multi-az.example.yaml)，
保存为 `values-production.yaml`，替换 zone 名、镜像 tag、StorageClass 和 Secret 名称：

```yaml
image:
  tag: replace-with-tested-multi-az-image
coordinator:
  backend: kubernetes
  replicas: 3
  auth:
    existingSecret: talon-admin-token
worker:
  replicas: 6
  persistence:
    enabled: true
    storageClass: talon-local
    size: 20Gi
  backend:
    existingSecret: talon-worker-backend
multiAz:
  enabled: true
  zones: [zone-a, zone-b, zone-c]
```

```sh
helm lint deploy/helm/talon --strict --kube-version 1.30.0 -f values-production.yaml
helm template talon deploy/helm/talon --namespace talon \
  --kube-version 1.30.0 -f values-production.yaml > rendered-talon.yaml
kubectl apply --dry-run=server -f rendered-talon.yaml
helm upgrade --install talon deploy/helm/talon --namespace talon \
  --create-namespace -f values-production.yaml
kubectl -n talon rollout status deployment/talon-coordinator
kubectl -n talon rollout status statefulset/talon-worker
```

API dry-run 前应先创建 namespace 和必要的 CRD；Secret/PV 是否可用还须实际启动验证。
当前 chart 的 Worker 后端 Secret 必须包含 `azure-account` 和 `azure-sas` 键，见
[Worker Secret 示例](../../deploy/kubernetes/worker-secret.example.yaml)；S3/GCS 等其他
后端需要按对应 Worker 配置适配部署，不能只替换 Secret 名称。

外部 etcd 模式改为 `coordinator.backend=etcd`，并配置
`coordinator.etcd.existingSecret`，格式见
[etcd Secret 示例](../../deploy/kubernetes/etcd-secret.example.yaml)。两种后端均为
Coordinator 授予集群范围的 `get/list/watch pods,nodes`，为 Worker 授予 `get nodes`。
已有 `multiAz.enabled=true` 的部署升级时，会新增 Coordinator 对 `nodes` 和 `pods`
的集群级只读 RBAC。升级后的 schema 7 Coordinator 会向读端发布 `zone_affinity=true`。

默认优先均衡分布，副本数可少于 AZ 数量；`multiAz.zones` 可限制新 Pod 的落点。
启用 `multiAz.strictSpread=true` 时需要 Kubernetes 1.30+，详见
[Helm 调度配置](../../deploy/helm/talon/README.md#multi-az-deployments)。
已有 Pod 的分布仍须现场核对，调度约束不会自动搬迁所有存量 Pod。

Worker 自动注入 `TALON_NODE_NAME=spec.nodeName`，通过仅含 `get nodes` 的 ClusterRole
查询 zone。若平台禁止 Node 查询，请注入与实际落点一致的 `TALON_ZONE`。

原始 YAML 的 Coordinator 拓扑 RBAC 和亲和性开关见
[原始清单部署说明](../../deploy/kubernetes/README.md#multi-az-client-discovery)。

## 4. 业务请求端配置

### Gateway sidecar：推荐的两跳本地方案

将 [S3 sidecar](../../deploy/kubernetes/gateway-s3-sidecar.yaml) 或
[Azure sidecar](../../deploy/kubernetes/gateway-azure-sidecar.yaml) 合入实际业务 Deployment。
替换业务/Gateway 镜像及凭据，保留 loopback bind；业务对象存储 endpoint 指向
`http://127.0.0.1:8080`（Azure 按模板附带 account 路径）。示例为 development mode，
适用于同 Pod loopback；不能直接创建面向网络的 Service 暴露该监听端口。

设置 `TALON_COORDINATOR_ADDR=talon-coordinator.talon.svc.cluster.local:7000`。
同 Pod 第一跳为 loopback；亲和性将第二跳限制在 Gateway 所在 AZ。

已有集中式 Gateway 必须保留其生产 TLS、认证与授权配置。Kubernetes Service 的
Topology Aware Routing / `trafficDistribution` 是偏好，可以跨 AZ；
`internalTrafficPolicy: Local` 限制的是本节点，也不是本 AZ。若第一跳要求严格同 AZ，
使用 sidecar 或每 AZ 独立 Service、仅选择该 AZ 的 Gateway，并确保业务调用匹配的
Service。不要仅凭 Service annotation 宣称两跳均不跨 AZ。

### SDK、FUSE 与 CLI

SDK、FUSE 和通过 Coordinator 执行读取或加载的 CLI 均可使用自动提示。
读端配置优先级、可选旧版 Node 查询以及 Rust/Java 的 `ZoneOptions` 见
[亲和性配置](zone-affinity.md#configuration-and-discovery)。

### 显式 zone 配置与网络路径

自动发现需要保留真实业务 Pod IP。若 SNAT、代理或 `hostNetwork` 影响识别，
请显式设置与调度匹配的 `TALON_ZONE`。亲和性开启且 zone 未知时，读和 LOAD 失败关闭。
以下为 zone-a 业务 Deployment 合并片段；zone-b/zone-c 分别使用匹配的硬调度和 env 值：

```yaml
spec:
  template:
    spec:
      affinity:
        nodeAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            nodeSelectorTerms:
              - matchExpressions:
                  - key: topology.kubernetes.io/zone
                    operator: In
                    values: [zone-a]
      containers:
        - name: application
          env:
            - name: TALON_ZONE
              value: zone-a
            - name: TALON_ZONE_AFFINITY
              value: "true"
```

显式注入时，必须验证 zone 与实际落地节点一致，且 Pod 重建后仍一致。

## 5. 验收：先证明成功请求本地，再验证故障关闭

```sh
kubectl -n talon get pods -o wide
kubectl get nodes -L topology.kubernetes.io/zone
kubectl auth can-i get nodes --as=system:serviceaccount:talon:talon-worker
# 使用原始 etcd 清单时，将账号改为 talon-coordinator-etcd。
for verb in get list watch; do
  kubectl auth can-i "$verb" nodes --as=system:serviceaccount:talon:talon-coordinator
  kubectl auth can-i "$verb" pods --all-namespaces --as=system:serviceaccount:talon:talon-coordinator
done
```

通过带认证的管理连接查看 `GET /api/v1/worker-membership` 和
`GET /api/v1/worker-discovery`，将 worker_id、zone、Serving 地址与 Pod/Node/PVC
逐一对应。不要用旧 `/api/v1/nodes` 代替持久成员清单。

| 场景 | 必须观察到的结果 |
|---|---|
| 已规划的 AZ 正常 | 各目标 AZ 有可用 Worker，读成功且命中本 AZ；若配置硬调度，同时核对 Coordinator 和 Worker 的实际分布 |
| 显式 AZ 白名单 | 新建的 Coordinator 和 Worker Pod 只落在名单内。空名单部署可在所有符合节点和存储约束的 AZ 调度 |
| 本 AZ 缓存冷 | 本地 Worker 回源并预热；重复读取命中本地缓存 |
| 本地 owner 离线或冲突 | 请求失败或按既定策略尝试同 AZ 候选；远端 Worker 不接到该读请求 |
| 本地 zone 无成员 / 客户端 zone 未知 | 严格模式读及 LOAD 失败，不选择全局 owner |
| 新增本地 Worker | 保持原客户端进程运行。在原本无本地成员的 AZ 手动提供容量并启动 Worker（启用白名单时先加入该 AZ）。注册并进入 Serving 后，客户端在成功刷新 discovery 后命中本 AZ Worker |
| 单 AZ 所有 Worker 不可达 | 该 AZ 请求失败；其他 AZ 独立验证仍能正常读 |
| LOAD / BatchLoad | 请求只发送至本 AZ primary；失败不改派远端 |
| Worker 保留 PVC 重启 | worker_id/zone 不变，地址或 instance_id 可变；恢复后重新本地服务 |
| Coordinator 单实例故障 | 其余实例服务，注册表不丢失；需单独测试客户端配置的控制面入口 |
| 业务 Pod 重调度 | sidecar/SDK 重新识别 zone；显式 zone 配置须与新节点匹配 |

测试用不同对象/范围产生实际网络读，并记录成功率、错误类型和目标地址。演练时应关闭
应用自行回源/跨 AZ 的上层重试，否则成功可能掩盖 Talon 本地失败。Gateway 默认
`TALON_GATEWAY_ROUTE=cache` 也可能自行回源兜底；验收可以用 SDK 或设为 `cache-only`
禁止 Gateway 自身绕过缓存路径。`cache-only` 不承诺 Worker 内部永远不回源。

Gateway 指标：`talon_gateway_zone_reads_total{zone_match}`、
`talon_gateway_zone_read_bytes_total{zone_match}`。开启亲和性后，成功的 Worker 读应为
`same`，`cross/unknown` 不增长。它们仅统计 Gateway 观测到的成功 Worker 读结果，不能证明业务到 Gateway 的第一跳、失败连接或 origin 流量没跨 AZ。
SDK 不暴露这些 Gateway 指标；应使用地址到 AZ 的映射、CNI/云网络流日志和请求计数
交叉验证。没有成功请求时，零跨 AZ 字节不是验收通过。

各语言的本地候选重试细节见 [策略参考](zone-affinity.md)。Talon 不提供跨 AZ
缓存副本或零流量费用保证。

## 6. 旧集群 zone 迁移

持久成员 zone 是逻辑身份的一部分。已有 `zone: null` 的 Worker 启用自动 zone 查询后，
若直接以相同 ID 注册不同 zone，会失败；心跳不会修复它。不要删除身份文件或 registry
来“解决”注册冲突。Chart 0.1 Deployment 到 StatefulSet 的卷迁移还须遵循
[滚动升级手册](../how-to/rolling-upgrade.md)，不能假设 Helm 自动保留旧临时卷。

推荐在维护窗口迁移，按以下顺序执行：

1. 备份完整成员注册表和存储清单，记录副本数、worker_id、PVC、PV、Node、实际 AZ。
   检查离线成员和 retirement tombstone；不得把这些记录当垃圾删除。
2. 暂停受影响业务请求，停止并隔离待迁移 Worker，等待实例撤销或租约过期。
   简单方案是将 Worker StatefulSet 缩至 0 并确认所有进程退出、PVC 保留；
   局部迁移必须能保证旧实例不会重新注册。记录恢复所需副本数，禁止两个实例共享磁盘。
3. 通过已认证的管理 API 再次 GET 完整成员注册表，在操作记录中保存返回文件。
   只修改经过核对的 member.zone；保持 worker_id、format_version、retired 和其他成员。
4. 使用返回的原始 `registry_revision`（包含合法的 null）执行完整 registry 的 CAS PUT。
5. HTTP 204 后确认 registry 中 zone 正确。若返回 409，重新 GET 并人工合并评审，
   不能替换 revision 后盲目重试。失败时保持旧实例隔离。
6. 配置与 PV 实际 AZ 匹配的 Worker zone discovery/调度，再恢复原副本数。
   验证相同 ID、相同缓存目录、正确 zone 和 Serving 状态，最后启用读端严格 affinity。

以下脚本只准备 CAS 请求；`zones.json` 是人工核对后的 `worker_id -> zone` 映射。
`TALON_ADMIN_URL` 指向受保护的管理 API，`TALON_ADMIN_TOKEN` 从部署团队的凭据渠道取得：

```sh
curl --fail --silent --show-error \
  -H "Authorization: Bearer ${TALON_ADMIN_TOKEN}" \
  "${TALON_ADMIN_URL}/api/v1/worker-membership" > membership-before.json
jq --slurpfile zones zones.json '
  {expected_registry_revision: .registry_revision,
   registry: (.registry | .members |= map(
     if $zones[0][.worker_id] != null
     then .zone = $zones[0][.worker_id] else . end))}
' membership-before.json > membership-update.json
```

检查映射中的每个 ID 都存在、没有漏改目标 ID，审阅完整 diff 并确认第 2 步隔离完成后：

```sh
curl --fail-with-body --silent --show-error -X PUT \
  -H "Authorization: Bearer ${TALON_ADMIN_TOKEN}" \
  -H 'Content-Type: application/json' \
  --data-binary @membership-update.json \
  -o membership-update-response.txt -w '%{http_code}\n' \
  "${TALON_ADMIN_URL}/api/v1/worker-membership"
```

变更活跃成员的 zone 会改变 topology token 和 placement，缓存热度可能下降，应预留重新预热能力。
回滚使用支持同一持久成员协议的镜像，保留 PVC 和 ID。需要恢复旧 zone 时，仍须停止/
隔离实例并通过新的 revision 执行 CAS；不能直接提交旧备份覆盖新成员。
关闭 affinity 会恢复全局 placement，允许跨 AZ 流量，不属于保持严格 AZ 限制的回滚。

## 7. Kubernetes 参考

- [Topology spread 与 minDomains](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/)
- [StorageClass volume binding mode](https://kubernetes.io/docs/concepts/storage/storage-classes/#volume-binding-mode)
- [Service traffic distribution](https://kubernetes.io/docs/concepts/services-networking/service/#traffic-distribution)
