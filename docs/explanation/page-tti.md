# Page TTI (Time To Idle)

Worker 的 paged L2 和 Small Store 缓存可以按最后访问时间回收。TTI（Time To Idle）表示连续未访问的时长，
成功访问会重新计时；不同于从写入时刻计算固定存活期的 TTL（Time To Live）。配置默认关闭；TTI 是本地缓存策略，
不会删除源对象，不涉及 write-back staging、WAL 或跨 Worker 副本元数据。

## 使用方式

```toml
l2_page_size_bytes = 1048576
page_tti_hours = 24
page_access_checkpoint_interval_minutes = 1
page_gc_interval_minutes = 10
file_cleanup_interval_hours = 1
# 以下批量限制用于水位淘汰和 Stale GC。
page_gc_scan_batch_size = 65536
page_gc_delete_batch_size = 1024
page_gc_io_concurrency = 4
```

24 小时仅为示例。对应环境变量为 `TALON_WORKER_PAGE_TTI_HOURS`。环境变量覆盖 TOML。
通过 [watched Worker 配置](../reference/worker-dynamic-config.md) 可热更新 TTI。
默认值见[配置参考](../reference/configuration.md#page_tti_hours)。

升级旧配置时同时更新 TOML 和环境变量。旧 TOML 名报未知字段错误，旧环境变量会被忽略。

| 旧配置名 | 当前配置名 |
| --- | --- |
| `page_ttl_ms`、`page_tti_ms` | `page_tti_hours` |
| `page_access_checkpoint_interval_ms` | `page_access_checkpoint_interval_minutes` |
| `page_gc_interval_ms` | `page_gc_interval_minutes` |
| `file_cleanup_interval_ms` | `file_cleanup_interval_hours` |
| `async_eviction_check_interval_secs` | `async_eviction_check_interval_minutes` |

新配置接受整数。例如，把 `86400000` 毫秒换算为 `24` 小时。TTI 和文件清理完成整轮扫描后再等待各自的间隔。
环境变量使用 `TALON_WORKER_` 加当前字段名的大写形式。

Rust 字段已改名为 `WorkerConfig::page_tti_hours`、`WorkerConfigPatch::page_tti_hours`
和 `PageGcConfig::tti_ms`，调用方需同步更新。
监控指标 `talon_worker_page_ttl_seconds` 改为 `talon_worker_page_tti_seconds`，
回收计数器的 `reason="ttl"` 改为 `reason="tti"`；自定义查询、面板和告警需同步更新。
仓库内的告警规则已使用新名，混合版本部署期间自定义规则需兼顾两种名字。

`page_tti_hours=0` 关闭按闲置时间的淘汰。访问时间记录、checkpoint、容量淘汰和 Stale GC 继续运行。
开启 TTI 需要 paged L2 或 Small Store，checkpoint 周期不得超过 TTI。

## 访问与回收语义

只有 `now - last_access > TTI` 才能因 TTI 回收，等于 TTI 时保留。
TTI 开启时，L1 命中、L2 成功读取、sendfile 成功获取覆盖范围的 FD 和新 page 成功提交会更新时间。
多 page 读取只更新涉及的 page；HEAD/stat、注册、心跳、扫描和 checkpoint 不续期。

超过 TTI 但未被 GC 认领的 page 仍可命中并续期。GC 认领后不能再获取新的缓存读取资源，
普通读取走已有 miss/回源路径，cache-only 读取保持原有 cache miss 语义。
公共客户端和 wire protocol 不变。

进程内时间从启动时的 Unix 时间锚点加单调时钟经过时长得到，避免运行中的时钟回拨。
重启时使用当前 Unix 时间恢复年龄，停机时间计入 TTI。记录缺失、损坏或位于未来时，
page 是可回收候选，实际访问仍可在认领前续期。跨重启时钟异常可能导致提前回收。

TTI GC 每轮完整扫描内存中的 page 元数据，并处理本轮所有回收候选。单次调度最多
检查 4096 个条目、保留 64 个候选，随后交还任务槽并立即续扫；批量配置不截断整轮。
扫描在 blocking pool 执行，不读取 page 数据文件，实际删除仍受
I/O 并发和删除速率限制，并在删除前重新校验访问和读者状态。
后台任务名为 `tti_gc`（原 `page_gc`）。除 TTI 过期回收外，它还重试容量/旧版本淘汰失败的 page 删除，并清理空目录，因此关闭 TTI 不会停掉整个任务。TTI 关闭后仅查询删除重试和空目录待办索引；健康状态不遍历 resident pages。现有 `page_gc_*` 配置和共享回收指标名称保持不变。

首次启动即可扫描；一轮扫描及删除尝试完成后，再等待 `page_gc_interval_minutes`。失败的删除留到下一轮重试。并发新加入或已越过游标位置的 page 可以留到下一轮。

TTI 是异步回收条件，不是物理空间释放期限。扫描间隔、删除限速、失败重试及在途 FD
都会影响空间释放延迟。容量淘汰可以在 TTI 到期前回收 page。

## 模块与并发协议

| 模块 | 职责 |
| --- | --- |
| `index/pages` / `residency/page_state` | resident page 行、读取 pin、原子状态与访问时间 |
| `page_lifecycle` | page 回收和 checkpoint 的可恢复扫描 |
| `page_access_store` / `page_access_shard` | 旧 block 元数据恢复、分片快照与 access journal、cache root 独占锁 |
| `page_cleanup` | 物理目录游标扫描、崩溃临时文件和无 page 目录的限量清理 |
| `page_gc` | 配置、mutation 所有权、指标 |
| `background`、`runtime/background` | 统一后台调度、共享资源预算、GC/checkpoint/清理/eviction 注册与退出 |
| `runtime/page_maintenance` | 配置恢复、`gc_once`、checkpoint 和统一 page 删除协议 |
| `runtime` | L1/L2/sendfile/cache-only 接入，提交事务及容量/旧版本淘汰 |
| `eviction` | 非破坏性候选选择、成功 unlink 后记账、RAII 容量 pin |
| `paged_store` / `index` / `memory_store` | 文件删除、FD 失效及成功后的 residency 更新 |
| Worker `main` / `uring_serve` | 启动恢复、后台任务、SIGINT/SIGTERM 及 ring 停止 |

page 状态是 `Resident -> Evicting -> Absent`；unlink 失败恢复 `Resident`，保留记账并重试。
候选携带 page handle 和选择序号。读取计数、删除认领、成功访问标记及失败重试原因
共用一个原子状态字；认领以 CAS 同时检查读取计数和访问标记，再复查 TTI。
读取先获得 guard 时 GC 跳过；GC 先认领时后续读取 miss。成功访问使旧候选失效，
即使时间戳仍处于同一毫秒。再次选择候选递增选择序号，不会让更早的候选重新有效。
扫描选择也用 CAS 确认状态未变，避免恢复已被并发访问取消的删除重试。
删除后旧 handle 永久关闭；重新提交同一 page 会创建新 handle。

同一 block 的提交、删除和空目录清理共用 mutation gate。
不同 block 独立执行；后端 fetch 在 gate 外。每次只获取一个 block gate，
内存状态锁不跨 I/O 或 await。容量和旧版本 page 淘汰复用 TTI 的删除协议。
磁盘残留清理按物理目录摘要协调，不要求能解析 `block.meta`。固定 256 个目录锁分片
由提交和删除以共享模式持有，再获取 block gate；清理以独占模式持有。
不同 block 的正常 mutation 可以并行，清理会短暂阻塞同一分片的 mutation。
容量候选在删除前复查策略句柄、pin 和当前容量压力；page 还通过上述认领协议
检查成功访问标记和读取保护，whole-block 保留现有策略检查。
候选被保护或删除失败时，从其他缓存单元补选；每轮最多尝试开始时的缓存单元数量，
同一单元本轮只尝试一次，避免持续失败或并发提交让容量治理无限循环。

删除顺序为认领、FD cache 失效、unlink、L1/bitmap/LRU/时间条目更新、空目录清理。
unlink 成功或 NotFound 才扣除驻留字节；失败保留重试状态，重试前再次检查新访问。
空目录清理失败会由后续扫描重试。元数据扫描使用稳定 block 槽位和有序 page key，
每批检查工作受预算限制，不一次复制全局 page 列表。
扫描达到删除预算时也停止并保留游标，不丢弃尚未尝试的候选，避免失败重试长期阻塞后续 page。

读取 guard 保持到 bytes 或 FD 已安全取得；之后无需让慢客户端阻塞 TTI。
已打开的 FD 可以在 unlink 后完成读取，最后一个 FD 关闭后内核才释放文件占用。
提交和删除由独立的 Worker 任务持有，调用者取消不会在 blocking I/O 仍执行时释放 gate。
提交后的容量及旧版本清理也由 Worker 任务持有，在释放 block gate 后继续完成。

当完整 block admission 与已有同版本 paged 缓存相遇时，补齐 paged 内容而不切换物理形态，
避免与 page GC/在途读取产生两套 residency 记账。

## 访问时间文件

Namespace Worker 的 page 驻留状态现由 [paged catalog](paged-catalog.md) 恢复，
不再写 `block.meta`，也不读取旧 `access.meta`。以下旧文件兼容规则仅适用于
独立的旧格式 store；新 Worker 不支持旧 paged 缓存迁移。访问时间使用分片快照加增量 access journal；普通 whole-block store 的淘汰语义不变。

```text
paged/
  ab/                         # BlockId 哈希的前两个十六进制字符，最多 256 个分组
    access.shard              # 本分组的访问时间基线快照
    access.log                # 固定文件，追加后续访问时间增量
    ab0123456789abcd.pages/
      0.page
      1.page
```

分片快照 `TLNSHR04` 和日志 `TLNPAL03` 都有 generation 和 page size。
每个 block 记录使用固定长度的地址（类型字节与 64 位 `DiskId`）、操作类型和 page 数量，
随后是按索引排序的稀疏 `(u32 page, u64 last_access_ms)`。独立 store 使用同目录名的哈希地址。
快照有整文件 XXH3-64 校验，每次增量写入一条带长度和 XXH3-64 校验的分片日志记录。
普通访问合并脏 page 的时间，结构变化替换整个 block 的年龄，空替换删除该地址的记录。
单分片快照或单次增量的主体上限为 64 MiB，超限报告错误并保留待保存状态。

启动先恢复 catalog 的驻留索引，再逐分片加载访问时间。只有同 generation 的日志可以应用到快照。
日志尾部不完整时保留完整前缀，完整记录校验失败时丢弃该分片的年龄。未来时间会使对应 page
的年龄无效。恢复只向 catalog 中现存的匹配 `DiskId` 和 page 写回年龄。

旧 `TLNSHR01`、`TLNSHR02` 和 `TLNPAL01` 中的年龄在升级时被视为未知。
普通后台周期会重建分片，现有 payload 仍可命中。开启 TTI 时，未知年龄的 page
可能被提前回收。namespace Worker 启动不扫描旧 `access.meta`。

访问只修改内存。索引的现有 page 策略条目同时持有稳定 page handle，L1/L2/sendfile
命中在同一次索引查询中取得读取保护，不再查询生命周期 registry 或 block 内的 page 表。
命中不获取 block 状态锁，不更新 block revision；revision 只跟踪提交和删除等结构变化。
单页命中不为 guard 分配数组；每个 guard 仍有一次 page Arc 克隆/释放，以及原子 pin/unpin。
成功访问标记、重试取消与 unpin 合并为一次 CAS。L2 字节读取保留 guard 到 L1 admission 完成。

TTI 开启时，每次成功读取仍取单调锚定时间；单次 sendfile 范围共用一个时间值。
时间戳只向前推进；同一毫秒或晚完成的较早读取跳过时间戳和 dirty 写入。
时间戳推进时更新本 page 的原子 dirty 标记。每个 page 在两次 checkpoint 采样之间
第一次变脏时，用 block 级原子最小值合并通知；通常只有整个 block 从干净变脏时，
才获取分片锁登记 dirty 摘要。同一 block 的其他 page 变脏只做原子操作，已变脏 page
的后续访问不重复通知，也不获取 block 锁。较早时间的补报（包括失败快照恢复）仍更新
分片摘要，以保留最早 dirty 时间。checkpoint 在采样 page 前原子重置 block 标记；
边界上迟到的摘要登记可能保守地触发额外 checkpoint，但不会漏掉新访问。
这些是路径上的开销减少，不代表已通过性能验收。
后台通过[统一调度器](async-eviction.md)轮转 256 个分片，每批处理一个分片；
批次完成后等待配置周期的 1/256（最小 1 ms）。同一 Worker 同时只有一个 checkpoint，
写入按 64 KiB 分块，使用共享 `background_io_max_mb_per_sec` 预算，默认 8 MB/s（十进制）；
实际全轮耗时可能因 I/O、数据规模和调度超过配置周期。显式 flush 遍历全部分片。
未变脏且成员未变化的分片在构造快照前返回。

常规 flush 从 dirty 摘要取得 block，每次持有索引锁最多采样 64 页，并在下一批采样前核对 block 实例。
采样、完整分片编码与校验在 blocking 线程完成，然后才发布到磁盘。
访问增量只编码脏 page，结构变化发送完整替换。每分片保留最多 8192 条已退役 block 的
删除记录，溢出时重建基线。

首次保存、启动后的首次 flush、写入失败后的重试和删除队列溢出会构造完整分片基线。
日志达到 `max(1 MiB, ceil(基线大小 / 2))` 后，下次有待保存变化时合并为新基线；因此不再每分钟
全量 dump，但仍有低频的分片全量遍历。正常 flush 直接追加固定 `access.log`，然后同步文件，
不创建新的增量文件。合并时写临时 snapshot、同步、原子替换并同步目录，随后发布同 generation
的空日志；两次发布之间崩溃时忽略旧 generation 日志。临时文件复用 `access.shard.tmp.` 前缀。

采样前先取走 block 的 dirty 摘要，再原子取走每个 page 的 dirty 标记，再读取时间戳，并记录 block 结构 revision。
随后发生的访问会留下新标记；保存失败或快照构造提前退出会恢复取走的标记及摘要。
成功保存只确认已采样的标记和结构 revision，不清除并发访问留下的新标记。
复制完成后释放状态锁，再执行磁盘 I/O。checkpoint 不持有 block mutation gate；
磁盘 I/O 期间的新访问、删除或新成员不能被误标为已保存。
调用者取消后，已接纳的 checkpoint 仍由 Worker 持有，完成发布及 dirty 状态更新。

保存周期不是误差上限。失败或积压会增加未保存窗口；一次丢失的访问就可能让
恢复的时间比实际时间老很多。允许这类提前回收，后续访问重新回源。
不存在异常重启后给所有 page 延长一个 TTI 的行为。

## 崩溃残留兜底

启动时，paged cache 按磁盘 hash shard 并行恢复，逐块写入索引，不再保留全缓存的
`StoredBlock` 中间列表。恢复线程数最多为 16，与 CPU 数解耦；这限制了
并发磁盘扫描与打开的目录数量。启动仍等待索引、分配空间记账、LRU 和访问时间恢复，
不会通过提前报告就绪来绕过缓存一致性检查。

日志 `cache index restored`、`cache runtime restored` 和
`worker cache recovery complete` 分别记录索引恢复、内存运行时恢复和总缓存恢复耗时。
这些时间不包括此前的身份和后端初始化，也不等同于 Coordinator 已确认 Worker 就绪。

手工性能验证可运行以下忽略测试（release 模式；测试目录和构建缓存必须在数据盘）：

```sh
TALON_RECOVERY_BENCH_BLOCKS=100000 cargo test --locked --release -p talon-worker \
  --lib benchmark_cache_startup -- --ignored --nocapture
```

设置 `TALON_RECOVERY_BENCH_PHASE=startup` 可只测完整恢复，避免之前的索引测试预热缓存。
默认测试构造一页一个 block 的稀疏文件，比较串行恢复和 1/2/4/8/16 个扫描线程，
然后分别测量完整缓存运行时恢复与被移出启动路径的清理。它不清空操作系统缓存，
因此不能替代目标节点上的冷启动验收。以 60 秒为目标时，应从进程启动计时到
Worker 实际 Ready 并成功读取已有缓存，并覆盖异常退出恢复、真实缓存规模和资源限制。

正式 `access.shard` 通过原子替换更新，不保留历史版本。异常退出留下的临时文件，
以及最后一个 page 删除后尚未清理的目录，由独立磁盘扫描回收：

- 启动持有 cache root 独占锁，恢复有效缓存的索引、空间记账和访问时间后接收请求。
  崩溃残留清理交给立即启动的后台任务，不再让第二次全量磁盘扫描阻塞启动。
  清理不依赖 residency 索引，因此无 page、缺少或损坏 `block.meta` 的目录仍可被发现。
- 后台每次完整扫描一圈，不受扫描/删除批量上限限制；完成后按独立的
  `file_cleanup_interval_hours` 等待，默认 1 小时。仍共享后台任务并发、
  I/O 并发和删除速率预算，删除失败留到下一轮重试。
  `page_gc_interval_minutes` 不影响文件清理；原先依赖 `page_gc_interval_ms` 调整文件清理频率的部署需改用
  `file_cleanup_interval_hours`。即使关闭 TTI 或切回 whole-block 读取模式，也继续扫描已有的 `paged/` 目录。
- 分片目录中的 `access.shard.tmp.*` 使用独立 checkpoint gate 清理；在途写入、未知文件和符号链接保留。正式快照即使为空也保留，避免恢复时重新启用旧 block 文件。
- 删除已识别的旧 `access.meta.tmp.*`，以及符合现有命名格式的 `block.meta.tmp.<pid>.<seq>`
  和 `<page>.page.tmp.<pid>.<seq>`。清理与在途提交/checkpoint 互斥，不按文件年龄猜测。
- 删除目录前重新检查：只允许剩余 `access.meta`、`block.meta` 两个普通文件或空目录。
  每次确认至多检查三个目录项，逐文件删除后使用非递归 `remove_dir`；存在 page、未知文件
  或符号链接时保留目录。目录读取错误不当作空目录。常规枚举预算外有这项常数开销。
- 扫描最多保留三级目录迭代器，不积累全局文件列表或无限重试队列。失败后推进其他目录，
  下一轮从磁盘重新发现；重启也能恢复清理。删除目录及元数据前重新检查是否已有新的 page。

这保证文件系统恢复可操作且后台持续运行后，已识别残留能够最终清理；永久 I/O 错误
或未知文件需要按告警排查。清理过程不改变有效 page 的访问时间或 TTI。

## 重启、failover、升级

- cache root 持有进程级独占锁。部署仍必须隔离旧版本实例，因为旧版不识别此锁。
- 启动先扫描 page、恢复访问时间和记账，再启动服务及后台任务。过期数据限速清理，
  不等待清空才接收请求。临时访问文件不作为有效 checkpoint；上述残留扫描会在启动时
  尝试一整轮，失败的路径留给后台重试。
- 正常退出等待已接纳的维护和 mutation，随后各 namespace/scope 的 Small Store 和 paged
  访问增量共享 1 秒窗口。Paged 增量另共用 16 MiB 写入额度。每个分片开始前检查时间，
  跳过需要重建、合并或无法立即取得锁和 I/O 槽的分片。增量在打开日志前按完整编码大小
  扣减额度，写入失败也会消耗额度。额度不足时可继续尝试后续分片。最终 paged 写入
  使用此额度，定期任务继续使用共享字节限速。
- 已开始的分片会完成采样、写入和同步，可能超过 1 秒。退出采样不清除 page 的 dirty 位，
  因此遇到锁竞争或额度不足可以直接跳过。Worker 的 20 秒总退出时限适用于整个流程。
- 同磁盘重启/failback 保留已保存年龄，incarnation、注册和 placement 变化不续期。
- 新磁盘/其他 Worker 使用自己的缓存状态，miss 按现有路径回源；没有访问时间广播。
- Coordinator 断连或后端暂不可用不暂停 TTI。后端不可用时，失去的缓存无法保证立即回填。
- 初次开启时旧 page 没有访问记录，可能集中回收。按 Worker 小批开启并观察回源压力。
- 回滚到无法读取 `TLNSHR04` 的版本后，已有缓存 payload 仍可读取，但新格式保存的年龄会变为未知。
  如果回滚目标启用了 TTI，未知年龄会被视为已过期，可能提前回收缓存并增加回源流量。
  回滚时按[滚动升级指南](../how-to/rolling-upgrade.md)在 canary 上观察提前回收和回源流量。
- 当前服务使用首个 cache dir，本功能不新增多磁盘调度。

<a id="diagnostics"></a>
## 监控与排障

所有新指标以 `talon_worker_page_` 开头，无 object/page 标签。

- `gc_scanned_total`：检查过的 page 数；`gc_batch_seconds`：单次调度片耗时；
  `gc_scan_seconds`：最近完整扫描各调度片的累计活动时间，含删除等待，不含片间调度排队。
- `tti_seconds`：配置的空闲过期时长；`0` 表示关闭按空闲时间回收。
- `gc_reclaimed_total`、`gc_reclaimed_bytes_total`：成功回收；`reason=tti|capacity|superseded|backend_deleted|ownership`；`ownership` 来自stale GC 中的[归属清理任务](ownership-gc.md)。
- `gc_delete_errors_total`、`gc_pending_retries`：删除故障和最近完整扫描看到的重试量。
- `access_dirty_blocks`、`access_oldest_dirty_seconds`：待保存的 dirty block 数量和最早变更的年龄。
- `access_pending_deletions`、`access_pending_rebuild_shards`：待保存的 block 删除数和待重建分片数。
- `access_checkpoint_bytes_total`、`access_checkpoint_errors_total`、
  `access_checkpoint_timestamp_seconds`：保存流量、失败和最近成功时间。
- `access_recovery_missing_total`、`access_recovery_corrupt_total`、
  `access_recovery_future_total`：恢复异常。
- `cleanup_scanned_total`、`cleanup_removed_total`、`cleanup_errors_total`：磁盘残留枚举、
  删除和错误计数。删除计数包含临时文件、孤儿 metadata 文件及空目录。
- `cleanup_pending`：最近完整扫描遇到清理错误的路径数量，属于扫描观察值。
- `cleanup_scan_seconds`、`cleanup_scan_timestamp_seconds`：完整磁盘扫描耗时及最近完成时间。

残留清理持续失败或 15 分钟未完成一轮扫描时告警，持续时间均为 5 分钟。
大容量缓存可能需要调整扫描预算或告警阈值；未知文件保留，需要人工确认后处理。

持续两分钟存在超龄 dirty block，或有待保存的工作且进度距上次成功已经超过三个 checkpoint
周期时告警。从未成功时用 Worker 运行时间判断。
这些是后台遍历观测值，并非每次访问同步维护的精确全局快照。

保存故障先检查目录权限、磁盘空间、I/O 延迟及 fsync 错误；它不停止活进程的内存 TTI，
但会增加重启后的回源量。删除故障检查权限/文件系统错误，不把逻辑回收计数当作物理空闲空间。
比较文件系统用量与 resident bytes 时，需要考虑未关闭的 FD、元数据文件和 whole-block 缓存。

## 验证

可注入时钟测试覆盖边界、续期、丢失 checkpoint 的重启、cache-only、读取保护、
请求取消、删除失败重试、sendfile FD 生命周期、限量删除和并发 page 提交。
现有 Tokio/io_uring 数据面回归测试也必须通过。

```sh
cargo test -p talon-core -p talon-worker --lib --bins
cargo clippy -p talon-core -p talon-worker --all-targets -- -D warnings
cargo fmt --all --check
just check-config-docs
cargo test -p talon-worker --lib page_tti_metadata_scale -- --ignored --nocapture
```

规模测试覆盖 10 万/100 万 page 的元数据访问、分批扫描和真实 checkpoint 文件写入。
它不生成对应数量的 page 数据文件，也不代表包含源存储、网络和数据页 I/O 的端到端性能。
生产上线仍需在实际 page size、磁盘、并发和热点分布下确认读 p99、回源压力与物理回收速度。
