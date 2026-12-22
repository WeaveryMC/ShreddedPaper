# Loom Region tick 控制原型

[English](LOOM_INTEGRATION.md) | **简体中文**

Loom 是一个实验性的分布式 Minecraft 服务端项目。这里的集成与 Fabric Loom Gradle 插件无关。

`shreddedpaper.yml` 中可选的 `loom` 配置用于连接本机 Loom sidecar，默认关闭。

## 已实现范围

- 在 tick 线程之外获取并续租完整 3×3 Region tick 足迹，不发布只完成一部分的足迹。
- 通过 `loom.owned-regions` 限制分配的 Region 中心；所有权失败按 Region 隔离，不使全局区块系统崩溃。
- 原子安装每个 Region 的共享 authorizer 和 epoch，使用 close generation 与 authorizer 所有者身份拒绝过期重装和越权清理。
- 在真实 `_tickRegion` 前再次校验锁定的 Region 集合，固定本次 tick 写入的 epoch，并在成功完成前重新校验。异步 tick 后的 track/flush 后续工作恢复 ShreddedPaperTickThread worker 亲和性。
- 在真实 Moonrise commit 与 `finishWrite` 边界执行 fencing；没有 authorizer 的正 epoch、已关闭 fence 和足迹外写入全部失败关闭。
- 最终保存前停止新 tick/探针和 tick 执行器，但最终 Moonrise RegionFile I/O flush 后才关闭 Loom 客户端与 fence。
- 支持 `minecraft:overworld` 等带命名空间的 world ID，存储路径转义命名空间分隔符。
- 提供默认关闭、仅控制台可用的 `loom-tick-probe`，用于隔离 tick 集成测试。

先从固定的 Loom 协议仓库启动开发 sidecar，再配置 `loom.enabled` 和匹配的 `loom.node-id`。sidecar 必须使用 loopback gRPC。

## 隔离 Region checkpoint 探针

独立的 `loom.checkpoint-probe-enabled` 默认关闭。它只在不启用 tick guard 的情况下启用控制台 checkpoint 实验，不要求 sidecar，只能用于无玩家的一次性世界。

`/loom-checkpoint-probe restore <region-x> <region-z>` 加载完整 8×8 Region，捕获区块/方块实体、实体切片和 POI NBT，写入带版本和 SHA-256 的 checkpoint；修改确定的箱子、命名实体和 POI fixture，再通过真实 Moonrise unload、有序保存和 reload 生命周期恢复。探针还注入一笔旧 epoch 写入并要求在 Region 前进后被丢弃。其显式 local-probe authorizer 不能替代普通运行时 tick admission 或共享/已关闭 fence。

独立运行命令为 `scripts/test-checkpoint-probe.sh /path/to/shreddedpaper-paperclip.jar /path/to/java`。它创建临时服务端目录，等待有界启动与探针结果，并在退出时停止进程、删除文件。

该实验不在 JVM 间传输数据，不恢复玩家或插件状态，不提供共享 world-store commit fence，也不证明自动 failover。区块比较排除正常 tick 会改变的 `LastUpdate` 和 `InhabitedTime`。Starlight 光照数组、状态和纯光照 section 会被规范化，因为相邻区块与加载顺序可能重算它们；`Heightmaps`、方块状态、生物群系、结构和其他非光照字段仍严格比较。动态方块实体配置通过受控箱子 fixture 校验；实体比较类型/UUID 身份集合，命名实体 fixture 另外校验详细状态。

## 有序双 JVM checkpoint 交接

默认关闭的 `loom.migration-probe-enabled` 启用仅控制台的双 JVM 有序交接实验。它需要无玩家的一次性世界、一个共享 coordinator、两个使用独立 checkpoint 目录的 sidecar，以及 loopback JVM-to-sidecar gRPC。sidecar 通过认证的 `/loom/checkpoint/0.2.0` libp2p stream 交换 checkpoint，coordinator 只保存元数据。两个一次性世界使用相同固定种子，因为这一 Region 切片不迁移 level 元数据；结构 NBT 仍严格比较，不以“种子相关”为理由忽略。

`loom-migration-probe prepare` 捕获源 epoch checkpoint，排空 Moonrise，准备下一权威 epoch，导出 checkpoint，并注入带唯一标记的旧 epoch 写入。只有真实 commit 边界返回 `STALE_DISCARDED` 且 Region 文件没有该标记时，准备才成功。`accept` 使用权威 join 计划，等待 drain 截止时间和安全余量，激活目标，并在恢复期间续租。目标校验区块、实体、POI 和 fixture，随后在 Region 线程外再次续租；只有真实新 epoch 写入返回 `COMMITTED` 且磁盘标记唯一可读，才发送绑定校验和的恢复回执。`complete` 携带 checkpoint ID，源 sidecar 必须看到匹配的持久化目标回执才转发完成。

commit 授权只覆盖迁移 Region。旧 epoch/非 owner 写入按 stale 丢弃。租约到期、coordinator 中断、身份错误、畸形响应等非 stale 授权失败保留写入并报告失败，不删除当前数据，也不卡死 Moonrise I/O。未注册的普通 Region 不发起授权 RPC。源端失败或完成后仍受 fencing，清理不会偷偷恢复 local-only 写入。

一次性运行脚本：

```bash
scripts/test-migration-probe.sh /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
scripts/test-migration-probe.sh --corrupt-checkpoint /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

普通模式还检查过早完成、源端真实 stale commit、完成后的目标所有权，以及 coordinator 停止后没有磁盘标记的 `AUTHORIZATION_FAILED`。中断断言不接受自然租约到期作为证据。损坏模式要求目标恢复与源端完成都失败且不产生恢复回执，随后源端旧写入必须被 stale-discard 且不落盘。这些只是 loopback、一次性世界集成检查，不是公网或生产证据。

## 在线不相交 Region tick 原型

`loom.owned-regions` 是可选的 `x,z` Region 中心列表，应用于所有维度。一次性在线脚本把 Region `100,100` 分给节点 A、`104,100` 分给节点 B；它们的 3×3 锁足迹和 Moonrise `.mca` 文件不相交。之后允许 A 尝试 `104,100`，证明共享权威在区块加载或 tick-start 回调前拒绝重叠获取。

`loom-tick-probe <region-x> <region-z> [iterations [run-id]]` 只在完整租约足迹和本地写 fence 就绪后启动，并在 Level 执行器上加载真实区块。开始/完成记录包含 run ID、owner、epoch、租约到期时间、单调时钟和墙钟时间。脚本还验证续租、未分配 Region 隔离、sidecar/coordinator 中断，以及失败后不得落盘的标记 Moonrise 写入。

为得到确定的并发证据，脚本只在临时测试环境设置 `LOOM_TICK_PROBE_BARRIER_DIR`、`LOOM_TICK_PROBE_BARRIER_RUN=baseline` 和 `LOOM_TICK_PROBE_BARRIER_PARTIES=2`。两个 JVM 都写入 admission 后到达记录，才继续 baseline tick。这是证明受保护区间重叠的测试 rendezvous，不是性能基准或生产 barrier。

运行命令：

```bash
scripts/test-online-region-ticks.sh /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

## 真实玩家普通 tick 与保存切片

普通 tick guard 也可以在不启用任何无玩家探针的情况下运行一个受限的真实玩家切片。服务端在 POSTWORLD 插件、玩家连接、首次世界保存和就绪公告之前，对每个初始维度中由本节点拥有的实际出生点 Region 完成预准入；其他配置中心仍按需获取。准入使用与 tick 相同的租约和 fence 路径。玩家加入时通过有界获取等待实际出生点足迹；无法准入时会明确断开连接。空 Region 的 ownership 故障仍隔离处理；有玩家的 Region 失去准入则请求异常但有序地停服，不再静默冻结玩家和退出任务。

一次性验收脚本让两个 JVM 使用相同固定种子。节点 A 拥有 Region `100,100`，节点 B 拥有 `104,100`，两者的 3×3 足迹不相交。两个独立 Java 测试客户端进程通过真实 loopback TCP handshake/login/configuration/play 数据包进入服务器，执行移动，并通过创造模式物品栏和物品使用数据包放置金块。它们不是 embedded-channel 模拟玩家，控制台也不代替玩家放置。两名玩家在线时执行普通 `save-all flush`，随后正常断开。

```bash
python3 -I scripts/test_real_player_gameplay.py /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

脚本要求 Overworld 在 `Done (` 前完成准入，并在在线及正常停服后检查持久化的玩家 tick 统计、玩家 NBT 位置/物品栏和 Anvil 区块中的精确目标方块。审计只等待异步玩家文件落盘；缺少 Region 方块时不会通过重试掩盖 Moonrise 保存失败。除下述受限玩家会话交接外，玩家数据仍保存在各节点本地。Region checkpoint 仍不包含玩家，也不提供跨 Region 一致性。

## WorldStore 单区块日志试验

显式启用的 `loom.world-store-probe-enabled` 只能用于 8×8 Region 的空一次性服务端。它把显式选中的一笔 `CHUNK_DATA` 保存发送给共享主存储，并要求收到持久化回执后才完成该探针写入。目标在自己的租约下读取最新版本并通过 Moonrise 物化区块。普通保存不会被重定向，日志恢复也不依赖源 worker 的 Region 文件。

运行隔离崩溃测试：

```bash
python3 -I scripts/test_worldstore_probe.py /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

脚本使用带独立 `--world-store` 目录的共享 Region 权威，检查两个 fixture 版本，强制停止源 JVM 和主存储，重启主存储，再在第二个一次性世界检查最新版本。单区块试验不包含实体、POI 或整区恢复。保存与重试契约见 Loom ADR 0010。

## 完整 Region 快照试验

同一个隔离 WorldStore 探针可以把完整 8×8 Region 保存为一份不可变 `moonrise-region-checkpoint-v1` payload。清单与全部 64 个区块/实体/POI 条目共享一次 journal 提交和一个 Region 序号，不是 192 次独立写入。快照前序形成独立链，提交序号仍与单区块 journal 共享。payload 上限为 64 MiB。

只能在一次性探针配置中设置 `loom.world-store-auto-save-interval-millis` 和 `loom.world-store-auto-save-regions: ["100,100"]`，两项默认都禁用。Region 列表与 `owned-regions` 一样应用于所有维度，但每个维度有独立的 world/epoch/sequence 状态。每个任务采用固定延迟，不与自身重叠。捕获和 POI 加载在 Region 调度锁内进行，checkpoint 编码和存储 RPC 在锁外进行。新 operation 必须先证明本地物化基线就是远端最新快照；空目标或旧目标必须先恢复，不能覆盖该快照。失败 operation 保留原 epoch、前序和原始字节。

首次恢复要求精确的下一权威 epoch 和空目标，并经过真实 Moonrise unload/save/flush/reload 生命周期。重复同一版本只做校验，不追加 journal；不同版本不能覆盖已物化目标。受控写入 drain 后，操作只移除自己安装的 armed authorizer，并把 Region 恢复为普通未 fencing 写入。所有权丢失仍必须 close，而不是 disarm。

控制台命令包括 `save-region`、`restore-region`、`region-status` 和仅用于负向测试的 `stale-region`。显式重试已完成保存时，通过 RPC 重放相同 operation ID、前序和原始 payload，并要求返回原回执。`pause-region-auto-save`、`resume-region-auto-save` 和 `stop-region-auto-save` 是确定性测试控制，不是生产管理 API。

使用 Java 25 或更新版本运行两次恢复验收：

```bash
python3 -I scripts/test_worldstore_region.py /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

这是周期 checkpoint 恢复，不是连续 WAL、普通 `save-all` 拦截、玩家/插件状态迁移、跨 Region 一致性、自动 failover 或零 RPO/RTO。journal、续租、重放和恢复边界见 Loom ADR 0011。

## 启动时恢复 Region

只在无玩家的一次性测试服务端中启用；配置要在启动时检查的 Region 中心：

```yaml
loom:
  world-store-probe-enabled: true
  world-store-auto-restore-regions: ["100,100"]
  world-store-auto-restore-timeout-millis: 60000
```

空列表禁用启动恢复。坐标应用于启动时加载的所有维度。检查在初始世界加载后进行，先于 POSTWORLD 插件、玩家连接和 tick。如果也启用了定时保存，所有保存目标都必须通过启动检查，定时任务在首次世界落盘后才开启。这仍然是隔离的 8×8 Region 试验，不可与其他 Loom 探针或普通 tick guard 混用。

- 日志和本地都没有该 Region 时，可首次启动，不做恢复，也不追加日志。
- 空目标可在精确的下一权威 epoch 写入已验证的快照，再通过 Moonrise 校验。目标应避开出生点和其他预加载区域。
- 不覆盖非空目标；只有磁盘上的 Region 数据与远端最新快照一致，才可只读复用，不追加版本。实体比较只额外忽略两个 Bukkit world UUID 元数据字段和 Spigot 运行年龄，其他 gameplay 状态仍严格比较。属性及永久 modifier 列表按 ID 而非 hash map 迭代顺序比较。本地部分缺失、已分叉或无法验证时一律停止启动。

所有目标共用一份启动恢复预算，包括等待租约和 RPC 重试。超时阻止新恢复工作，但不强行打断已开始的磁盘 I/O；停服前要等清理完成。这不是跨 Region 事务：后续 Region 失败时，前面的 Region 可能已经写入，但服务端不会进入就绪状态。

使用 Java 25 或更新版本在一次性回环世界运行验收：

```bash
python3 -I scripts/test_worldstore_startup_restore.py /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

## 在线保存性能建议（M3）

在线 WorldStore 写穿下，每个变更 chunk 的本地租约/epoch 检查在 JVM 内完成，权威租约/epoch 仍由 sidecar/authority 在 CommitChunk 的 `WithWritableLease` 内再次校验；不要把 sidecar 不可达变成静默本地提交。Moonrise 的 I/O 线程默认值偏保守：`chunk-system.io-threads: -1` 会被视为 1，所有 chunk 保存请求在该 I/O 线程上串行执行。建议在 `config/paper-global.yml` 中按节点核数显式配置：

```yaml
chunk-system:
  io-threads: 4   # 建议 4；8 核以上可考虑 4–8
  worker-threads: 4
```

- `io-threads` 影响 chunk 保存/加载的 I/O 并发；`worker-threads` 影响压缩/生成等 worker 任务；两者都应按节点核数与共享磁盘能力调整。
- 提高并发不会放宽租约、epoch fencing、stale discard 或 UNCONFIRMED 失败语义；调整前应确认 authority/WorldStore 的 bbolt fsync 容量与 RPC 超时。
- 未变化 payload 的 digest 短路只有在通过一次权威 `ReadRegionHead` 的 lease/epoch/过期校验后才会跳过 CommitChunk；旧 owner、过期 lease 或 sidecar 不可达不会变成静默本地提交。本地 authorizer 也会作为纵深防御拒绝已过期 lease。
- 可选在线合批：设置 `loom.world-store-batch-commit-enabled: true`（默认 `false`），配合 `loom.world-store-batch-max-entries`（1–64，默认 32）与 `loom.world-store-batch-max-delay-millis`（0–100，默认 2）。只把同 world/Region/epoch 的写入合并为一次 `CommitBatch`（≤64 条 / 4MiB，一次 bbolt 事务与 fsync），需要 `chunk-system.io-threads >= 2`（建议 4+）才能收集到多条。每次 leader 调用最多处理一个批次，随后把 leadership 交给下一个等待调用者；不会跨多批继续持有 `LoomWorldStoreOnline` 的 256 桶 hash 条带锁（同一桶的 key 串行，所以一批只能收集不同桶的条目）与 Region read fence。批构造/执行中的 Error 会把所有已 drain/in-flight waiter 以 IOException 完成并清理 lane，不会让 waiter 阻塞持锁。`FAILED_PRECONDITION` 仍为 stale discard，`ABORTED` 回退到现有单 chunk 冲突恢复，`UNAVAILABLE` 用相同 operation ID 幂等重试一次，其他失败保持 UNCONFIRMED。默认 `false` 不改变单 chunk 路径。
- 原始基线中每组 1232–1236 个 chunk 的停服保存受“单 I/O 线程 + 每变更 chunk 两次顺序 RPC”限制；现在每 chunk 仅保留一次 CommitChunk，但仍是一次 bbolt 事务/fsync。JVM 侧 `CommitBatch` 落地是下一步吞吐优化。
- 启动日志会打印 `Paper is using X worker threads, Y I/O threads`；在线 WorldStore READY 时会额外提醒 Moonrise I/O 线程数过低（<4）。

### 在线 WorldStore 恢复与 persistent chunk tickets

- `minecraft:chunk_tickets` 仍在 SavedData allowlist 中，并在关卡加载前恢复。启用在线 WorldStore（`loom.world-store-enabled: true`）时，恢复后的 persistent tickets 不会在 `MinecraftServer.prepareLevel` 激活，而是延迟到所有目标 Region 恢复完成后：`Preparing level` 阶段只输出 `LOOM_WORLDSTORE_ONLINE_PERSISTENT_TICKETS_DEFERRED world=<w>`；在恢复屏障内、`LOOM_WORLDSTORE_ONLINE_READY` 与 gameplay admission 之前输出 `LOOM_WORLDSTORE_ONLINE_PERSISTENT_TICKETS_ACTIVATED world=<w>`。
- 原因：恢复出的 forced ticket（例如 chunk `800,800`、ticket level 31）会在关卡准备阶段加载 5x5 的 persistent chunks，可能使某个 Loom Region（例如 `99,99`）在 `startAfterLevels` 之前已处于 loaded 状态。`restoreRegion` 需要按 journal 重写本地文件，此时会 fail-closed 抛 `online WorldStore startup cannot rewrite a loaded Region ...`；该失败若崩溃，崩溃保存会留下 journal 无记录的本地 chunk，随后在同一 world 目录重试会再次 fail-closed：`local CHUNK_DATA data is missing from WorldStore at <x>,<z>`。延迟 ticket 激活让恢复先完成本地文件重写，ticketed chunks 再从恢复后的文件加载；loaded Region guard 与 local-vs-journal 检查保持 fail-closed 不变。
- 失败语义：Region 恢复或 ticket 激活失败都会设置 `abnormalExit`，不输出 READY、不进入 tick/admission，tickets 不会应用到半恢复的世界。
- 重试/运维注意：未达到 READY/所有权的失败启动不得在同一派生 world 目录上重试。每次尝试的 `server.log` 必须归档保留（不要删除/覆盖）；仅当 standby 从未 READY/成为 owner 时才可在干净重试前清理其派生的 `world/`、WorldData markers、`session.lock` 与 activation token 状态；曾 READY/owner 的 world 绝不能清理。否则应 fail-fast，不要循环重启。非在线模式保持 `prepareLevel` 的原版激活点。

### 在线 WorldStore 恢复计时遥测（t21 Phase 0）

启动恢复与 failover 现在输出毫秒耗时日志，不改变任何 fencing/顺序/失败语义：`LOOM_WORLDSTORE_ONLINE_RESTORE_BEGIN targets=<n> centers=<...>` 在串行 Region 循环前输出；每个 Region 输出 `LOOM_WORLDSTORE_ONLINE_RESTORE_REGION world=<w> region=<x>,<z> duration_ms=<ms> total_ms=<ms>`（含无历史 Region），有历史 Region 的 `LOOM_WORLDSTORE_ONLINE_RESTORED` 增加 `acquire_ms read_ms chunks_ms rewrite_ms duration_ms`；空 Region 输出 `LOOM_WORLDSTORE_ONLINE_RESTORE_EMPTY`；`LOOM_WORLDSTORE_ONLINE_FORCE_HANDOFF ... duration_ms=<ms>` 记录 ForceHandoff RPC 耗时；`LOOM_WORLDSTORE_ONLINE_READY ... restore_ms=<ms>` 追加恢复总耗时；`LOOM_GAMEPLAY_ADMISSION_DONE targets=<n> duration_ms=<ms>` 标记启动 tick 准入完成。耗时使用 JVM 单调时钟，既有 key=value 字段保持不变以兼容解析。这些字段只做观测；产品侧接管耗时必须以这些锚点（及 failover 监督进程的计时字段）为准，不能用测试编排的 SSH 耗时。

## WorldData level.dat 发布与启动前恢复

这是一个默认关闭的实验切片：在普通保存之后把全局 `level.dat` 发布到 Loom WorldData 日志，并在首次读取世界数据之前从权威日志恢复最新副本。配置如下：

```yaml
loom:
  world-data-enabled: false
  world-data-world: "minecraft:overworld"
  world-data-restore-fallback-enabled: false
  world-data-saveddata-enabled: false
  world-data-saveddata-extra-allowlist: []
  world-data-max-pending-publishes: 64
  world-data-max-pending-bytes: 67108864
  world-data-publish-threads: 4
```

- 本地 sidecar 必须通过 loopback 可达，并且**先于 JVM 启动**；必须填写 `node-id`。WorldData 读写由 spawn Region `(world-data-world,0,0)` lease 授权，因此本节点必须能够获得并持有该锚点 lease。非锚点 owner 默认 fail-closed，不会抢占所有权。
  - 锚点 lease 由专用 keeper 持有：启动恢复与发布前都会 acquire 并紧接着 renew（Loom `Acquire` 不会延长已有 TTL），后台心跳在距离过期 `renewal-margin-millis` 前按 `renewal-interval-millis` 续租。续租失败、过期、owner/state 变化或 epoch 变化会标记锚点丢失（`LOOM_WORLD_DATA_ANCHOR_LOST`）、清除本地租约并 fail-closed，等待重新获得租约。仅当 `Acquire` 返回 `FAILED_PRECONDITION`/`ABORTED` 时才尝试一次 `ForceHandoff`；Loom 仅在 coordinator placement 已把本节点指定为该锚点 owner 时授权。`renewal-margin-millis` 必须为正且不大于 `lease-duration-millis`，`renewal-interval-millis` 必须不大于 margin 且小于 lease 时长。Loom Region runtime 存在时也会把续租结果 adopt 到其租约表。
- 启用前必须把 coordinator 和所有 sidecar 同步升级到包含 WorldData RPC 且 store schema v2 的 Loom 构建；升级后禁止降级。与 Loom schema runbook 一致：已有 v1+feature/manifest 库必须先用新二进制迁移，禁止先用旧 PR53 二进制打开。
- **发布：** save-all 钩子在 `DedicatedServer.saveAllChunks` 的 `super.saveAllChunks` 之后（全局 `level.dat`、SavedData 与区块已写盘）、save-complete 通知之前运行。当 `super.saveAllChunks` 返回 `false`（包括全局/每维度 SavedData flush 发布失败）时不发布新的 `level.dat` 元数据（`LOOM_WORLD_DATA_PUBLISH_SKIPPED reason=save_all_failed`）且钩子返回 `false`；`saveAllChunks` 返回 `savedChunks && worldDataSaved`，避免本地保存失败被一次成功的元数据发布掩盖。`MinecraftServer.tickServer` 的自动保存通过 `saveGlobalData(false)` 写 `level.dat`、不经过 `DedicatedServer.saveAllChunks`；该路径现在会在写入成功后异步发布确切的 `level.dat`（`afterGlobalSave`），写入失败则不发布。调用线程捕获此刻确切的字节。`flush=true`（`/save-all flush`、首次保存、停服 flush）提交到有界发布线程池（默认 4 个 worker，可用 world-data-publish-threads 1..16 配置；不同 target 可并行、同一 target 严格保序）并等待结果（包括 SavedData 发布）；失败会让 `saveAllChunks` 返回 `false`，`/save-all flush` 报告失败。flush 快照优先于更早的异步快照并允许越过常规异步队列上限，不会被队列拒绝；其等待预算会随前方排队的快照数量放大。排队中的 flush 还是跨 target 屏障：只要有 flush 快照在排队或在飞，其他 target 不会启动新的异步发布；同一 target 已有在飞发布时，排队的 flush 会在该发布完成后立即派发。`flush=false`（自动保存）捕获同样字节并排队到有界后台队列：同一文件的重复保存会合并为最新字节并共享同一个 completion；不同异步 key 超过 `world-data-max-pending-publishes`（默认 64）或队列总字节超过 `world-data-max-pending-bytes` 会被拒绝（`LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED`）并返回 `false`；`flush=true` 会等待最新合并结果。不替换或阻塞磁盘保存，后台失败会记日志并留待重试。停服会丢弃排队中的异步快照（日志记录真实丢弃数）、有界等待进行中的发布、以失败完成其 completion，并逐个 try/catch 关闭锚点 keeper。既有玩家数据保存/发布屏障不变。`world-data-enabled=false` 时保留原先 `level.dat` 写入返回/异常语义；同一 storage 的写入串行化修复在启用/禁用两种模式都生效，只有启用 SavedData 复制时才走原子写与发布路径。
- 每次提交使用 SHA-256 checksum、来自权威 head 的每 `level.dat` CAS `previousSequence`、世界级 `version`/`writtenEpoch` receipt、新的非零 16 字节 `operationId` 和权威 `(world-data-world,0,0)` epoch。若远端 head checksum 已与本机保存相同，不创建新版本，只把本地 marker 对齐到该 receipt（`LOOM_WORLD_DATA_PUBLISH_SKIPPED reason=already_current`）。
- **UNCONFIRMED / 冲突语义：** `DEADLINE_EXCEEDED`、`UNAVAILABLE`、`UNKNOWN`、`CANCELLED`、`INTERNAL`、`RESOURCE_EXHAUSTED` 保留同一操作；marker 不推进。下一次发布会先读权威：如果已提交就从 receipt 解析；若 `level.dat` 不存在则用相同 `operationId`、`previousSequence` 和完全相同 payload 重试（幂等 replay），不会为不确定写入生成新操作。`ABORTED`/`ALREADY_EXISTS` 是版本冲突，`FAILED_PRECONDITION`/`PERMISSION_DENIED` 是 fence/lease 失败，其余拒绝是确定性失败；这些会清除 pending 并 fail-closed。无法解析的 pending（例如权威 head 已变为不同内容）会阻止后续发布，直到运维处理或重启。pending 不持久化；重启时由恢复比较和本地 checksum 决定 fail-closed，而不是假装写入成功。
- **恢复：** 钩子在 `Main` 中创建 level access/lock 之后、首次读取 `level.dat` 之前（早于 `DedicatedServer.loadLevel`）。通过本地 sidecar 获取同一 spawn 锚点 lease，读取 `ReadWorldHead` 和 `ReadWorldData`，校验 receipt 与 head/checksum，并与本地 applied marker（`.loom-world-data-level.properties`，format 1：world/name、version、sequence、checksum、writtenEpoch、writerNodeId）及 `level.dat` 实际 SHA-256 比较。
- 恢复决策：
  - 远端无记录且本地无文件/marker：全新世界，跳过（`LOOM_WORLD_DATA_RESTORE_SKIPPED reason=no_remote_fresh`）；
  - 远端存在、无 marker、本地无文件：恢复；无 marker但本地 checksum 等于远端：初始化 marker 并跳过；无 marker 且本地不同：冲突；
  - marker 有效、本地 checksum 等于 marker、远端 version 更新且 checksum 不同：恢复；仅世界 revision 前进但 checksum 相同：更新 marker 并跳过；
  - 同 version 但 receipt 元数据/checksum 不同、本地 version 领先、marker 有效但本地文件缺失、本地字节与 marker 不匹配、marker 无效、远端 receipt 损坏，全部 fail-closed；认证/lease 拒绝也 fail-closed；
  - marker 落后于远端但本地字节已等于远端 checksum（例如原子替换与 marker 写入之间崩溃）：恢复 marker 并跳过；
  - 只有显式设置 `world-data-restore-fallback-enabled: true` 时，才允许在权威不可达或远端尚无 `level.dat` 时保留本地 `level.dat`，且 marker 必须缺失或有效并与本地 checksum 一致。它不会覆盖已检测到的版本/内容冲突、无效 marker、本地/远端坏数据或授权失败。
- **本地原子写：** 远端 payload 写入临时文件并 fsync；若存在常规 `level.dat`，先 fsync 复制到临时文件，再原子替换为 `level.dat_old`；新临时文件原子替换 `level.dat`；最后原子写 marker。`level.dat` 不会出现半写状态，失败时清理临时文件。数据替换与 marker 写入之间崩溃由上面的 marker 恢复分支修复；冲突/损坏状态 fail-closed 并保留本地证据。
- 日志使用 `LOOM_WORLD_DATA_PUBLISHED`、`LOOM_WORLD_DATA_PUBLISH_SKIPPED`、`LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED`、`LOOM_WORLD_DATA_PUBLISH_CONFLICT`、`LOOM_WORLD_DATA_PUBLISH_FENCED`、`LOOM_WORLD_DATA_PUBLISH_FAILED`、`LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED`、`LOOM_WORLD_DATA_PUBLISH_QUEUE_COALESCED`、`LOOM_WORLD_DATA_ANCHOR_LOST`、`LOOM_WORLD_DATA_SHUTDOWN`、`LOOM_WORLD_DATA_RESTORED`/`LOOM_WORLD_DATA_RESTORE_SKIPPED`、`LOOM_WORLD_DATA_RESTORE_FALLBACK`、`LOOM_WORLD_DATA_RESTORE_FAILED`，并按情况带 world/version/sequence/checksum/epoch/operation。

### WorldData level.dat 运维说明

1. 启用前备份世界目录（`level.dat`、`level.dat_old`、`.loom-world-data-level.properties`）与 Loom WorldStore。marker 是 applied-version 记录，不是备份。
2. 先启动本地 sidecar（以及 coordinator/authority）。启用 `world-data-enabled` 前把所有 coordinator/sidecar 同步升级到 WorldData-capable 且 schema v2 的 Loom 构建；升级后禁止降级。禁止用旧 PR53 二进制打开尚未迁移的 v1+feature/manifest 库。
3. 只允许在拥有 spawn 锚点区域 `(world-data-world,0,0)` 的节点启用；不要用 force-handoff 或 placement 技巧抢占锚点。探针/隔离测试除非提供 authority，否则保持关闭。
4. 先在一次性世界验证：`/save-all flush` 后看到 `LOOM_WORLD_DATA_PUBLISHED`；停服重启后看到 `LOOM_WORLD_DATA_RESTORE_SKIPPED reason=applied`；再由第二节点写入更新版本，验证 `LOOM_WORLD_DATA_RESTORED` 与 `level.dat_old`。
5. 恢复失败（`LOOM_WORLD_DATA_RESTORE_FAILED`）时停机检查 marker、本地字节、`level.dat_old`、authority head/read receipt 与日志。不要盲删 marker 或覆盖 `level.dat`；本地领先/损坏/冲突时选择备份或权威恢复路径并记录决策。
6. `PUBLISH_UNCONFIRMED` 时保持同一 pending（同一进程）让下一次保存读取/解析；不要手改 marker。重启后交给恢复判断：远端字节一致可恢复，内容冲突会 fail-closed。`PUBLISH_SKIPPED` 表示无需新版本。
7. `flush=true` 失败会向上报告（包括 `/save-all flush`）；`flush=false` 失败记录日志并在下次保存重试。两者都要监控。
8. 基础开关只覆盖全局 `level.dat`；设置 `world-data-saveddata-enabled: true` 后会增加下述固定 SavedData allowlist。动态 maps、command storage、插件 PDC、RecipeManager/迁移文件、区块/实体/POI payload 与玩家数据仍**不在**范围内；需单独备份，不能把它描述为整世界复制。真实 4 节点 NAS failover/kill-9 验证属于后续 M3 验收。

### WorldData SavedData allowlist（可选开启）

`world-data-saveddata-enabled: true`（默认 `false`，且 `world-data-enabled` 为 `false` 时完全无效）使用与 `level.dat` 相同的每 `(world,name)` 引擎发布一组固定 SavedData 文件。每个文件有独立的 WorldData name、marker、sequence、checksum、pending 操作和 version；**保存是每文件独立的，不是跨文件事务**（仅 per-file RPO）。不支持复制删除/重命名（WorldData 没有 delete/tombstone RPC）。

- **world key 与 name 映射：** 全局 `world/data` 目录使用 `world-data-world` key（默认 `minecraft:overworld`），name 为相对世界根目录的路径（如 `data/minecraft/world_clocks.dat`）。每个维度的 `dimensions/<ns>/<path>/data` 目录使用**维度标识作为 world key**（如 `minecraft:the_nether`、`minecraft:the_end`），name 如 `dimensions/minecraft/the_nether/data/minecraft/game_rules.dat`。`level.dat` 的 marker/name 格式保持不变。
- **内置 allowlist（M2）：** 全局 `minecraft:world_clocks`、`minecraft:scoreboard`、`minecraft:custom_boss_events`、`minecraft:random_sequences`、`minecraft:stopwatches`（`data/minecraft/*.dat`）；每维度 `minecraft:game_rules`、`minecraft:weather`、`minecraft:world_clocks`、`minecraft:world_border`、`minecraft:ender_dragon_fight`、`minecraft:raids`、`minecraft:wandering_trader`、`minecraft:scheduled_events`、`minecraft:chunk_tickets`、`minecraft:world_gen_settings`、`paper:level_overrides`、`paper:metadata`（`dimensions/<dim>/data/<namespace>/<path>.dat`）。动态 `maps/*`、`command_storage`、插件 `paper:persistent_data_container`（PDC）以及 metadata/迁移/非 SavedData 文件因名称无界/动态或属插件状态而默认排除。`world-data-saveddata-extra-allowlist` 可按 `global:<namespace>:<path>` 或 `dimension:<namespace>:<path>` 追加固定 id；启动时校验语法和路径段，map 风格 name 仅在显式列出时纳入。
- **锚点：** 每个 world key 都需要自己的 `(world,0,0)` 锚点 lease，由 keeper 持有并续租。全局 key 使用 `(world-data-world,0,0)`；`minecraft:the_nether`/`minecraft:the_end` 的 SavedData 因此要求本节点持有 `(minecraft:the_nether,0,0)` 与 `(minecraft:the_end,0,0)` lease。Loom 协议固定使用 `(world,0,0)` 锚点，不是维度 spawn Region；生产 placement 必须把这些 `(0,0)` 锚点 footprint 分配给 owner 节点。包含 `/` 的维度标识不能作为 WorldData world key，启用 SavedData 时会在启动阶段 fail-closed。lease 缺失/被拒绝时恢复与发布都会 fail-closed。
- **恢复顺序：** `level.dat` 在 `Main` 首次读取前恢复；**overworld** 维度的 allowlist SavedData（含 `world_gen_settings.dat`——`Main`/`LevelStorageSource.getLevelDataAndDimensions` 在读取 level data 时会读 `dimensions/minecraft/overworld/data` 下的该文件）在同一个 `Main` 恢复钩子中紧接 `level.dat` 恢复，早于任何 level data 读取、`WorldFolderMigration` 与 `getLevelDataAndDimensions`（随后 `PaperWorldLoader` 对 overworld 的恢复是幂等的；全新节点会读回远端权威的 `world_gen_settings.dat`，而不是用 `server.properties` 再生）；全局 allowlist SavedData 在 `MinecraftServer` 构造器创建全局 `SavedDataStorage` **之前** 恢复；其他维度的 allowlist SavedData 在 `PaperWorldLoader.getWorldInfoAndData` 中、`WorldFolderMigration` / `loadWorldData` / `loadWorldGenSettings` **之前** 恢复。SavedData 不使用 `world-data-restore-fallback-enabled`：sidecar/authority 不可达、远端无记录但本地有文件、本地有文件且 marker 缺失但远端内容不同、marker 无效、NBT/checksum 损坏或冲突都会拒绝启动。完全全新的文件（本地无文件、无 marker、远端无记录）跳过。
- **校验与本地写入：** 远端 payload 必须为 1..16 MiB、与 head/receipt checksum 一致且能解析为带 `data` compound 的 gzip 压缩 NBT（存在但为空的 `data: {}` 也合法）；无效 payload 不写本地、不推进 marker。恢复写入临时文件并 fsync，再原子 rename（必须支持原子 rename，不做非原子回退），旧本地文件保留为 `<file>.loom-backup`；损坏本地文件保持原位并额外复制到 `<file>.loom-quarantine-<millis>`。marker 位于每个文件旁，名为 `.loom-world-data-<filename>.properties`（`level.dat` 保持 `.loom-world-data-level.properties`），保存 `format=1`、`world`、`name`、`version`、`sequence`、`checksum`、`writtenEpoch`、`writerNodeId`、`size`；旧版无 `size` 的 `level.dat` marker 仍被接受。marker 的 `size`/checksum 比较在读取远端 head 之后进行：若崩溃留下更新后的本地 payload（即使长度不同）且其 checksum 等于远端 payload、marker 仍是旧版本，则恢复 marker 而不是直接 `local_corrupt`。
- **发布：** 打过补丁的 `SavedDataStorage` 序列化确切字节、原子写盘，只有本地写入成功后才调用 publisher。相邻保存周期按 storage 串行：写任务只在前一个 `pendingWriteFuture` 完成后创建，旧快照不会覆盖更新的本地文件或被晚提交。启用 SavedData 复制时，写失败、发布失败或队列拒绝会重新标脏；异步发布 future 会被跟踪，异步发布失败会重新标脏并记录 `LOOM_WORLD_DATA_SAVED_ASYNC_FAILED`，下一次保存周期（含 `saveAndJoin()`）会先重新应用 worker 线程记录的失败再收集脏数据；`saveAndJoin()` 还会等待先前已调度但尚未完成的写周期、等待其进行中的异步发布、用 `flush=true` 重新发布脏数据，并在此前有异步失败时报告失败。`flush=true`（`saveAndJoin`、`/save-all flush`、停服）真正等待 Loom 发布（不只是本地写+入队）并传播失败，使 save-all 报告失败；`flush=false`（自动保存）使用有界合并队列。`world-data-saveddata-enabled=true` 时，被打补丁的 `SavedDataStorage` 写出的**所有** SavedData——包括非 allowlist 的本地文件（如 `maps/*`、`command_storage` 与插件 PDC）——都走同一 temp 文件 + fsync + 严格原子 rename 路径，本地写失败会把该数据重新标脏并让本次保存（含 `saveAndJoin()` / `/save-all flush`）报告失败，而不再只记日志；发布仍只限于 allowlist id，非 allowlist 文件不访问网络。SavedData 禁用时保留原先 Loom 前写入路径、吞 IOException、返回值与异常语义（含 WorldData 关闭时的 legacy `saveDataTag` 返回语义）。`UNCONFIRMED`/pending 按 `(world,name)` 独立记录，一个文件的 pending 不阻塞其他文件。
- **首次启用 / baseline：** 本切片没有自动 baseline 模式。在已有世界上启用 SavedData 时，若本地 allowlist 文件没有匹配的 marker/远端记录，恢复将 fail-closed；请使用全新世界（文件首次写入即发布）、预先写入 Loom WorldData 记录，或完整备份后移走 allowlist 文件再首次启动。不要用 `world-data-restore-fallback-enabled` 绕过（该开关只对 `level.dat` 生效）。

## standby 激活门原型（t21 Option A）

`loom.standby-enabled: true`（默认 false）启动一个预热的 standby JVM，并在早期 `Main` 恢复钩子（`LoomWorldData.restoreBeforeWorldLoad`）开头暂停——位于 `level.dat`/SavedData 恢复、level 数据/`WorldStem` 读取、`MinecraftServer` 构造、level 加载、WorldStore 恢复、authority RPC、tick/游戏准入之前；等待时输出 `LOOM_STANDBY_WAITING`。仅原型；勿在已有/公共服务器启用。

```yaml
loom:
  standby-enabled: false
  standby-activation-file: loom-standby.activation
  standby-poll-millis: 200        # 50..5000
```

- 等待期间不做 authority/WorldStore RPC、不 tick、不做准入；调用点 `validateAndCreateAccess` 产生的 `session.lock` 是原型对零世界目录写入的唯一豁免，standby 停止时释放。
- 激活通过本地 token 文件（原子写，如 tmp+rename；放在世界目录之外），`key=value` 行：`protocol_version=1`、`node_id`、`owner_node_id`（均等于 `loom.node-id`）、`unit`、`placement_generation`（>=1）、`expected_lease_epoch`（>=0）、`activation_nonce`（32–64 位小写 hex）、`issued_at_ms`、`ttl_ms`（1..3600000）。
- 门先原子认领 token（`.claim-<uuid>`）再校验并消费（`.consumed-<nonce>`）；已消费 nonce 追加写入 `<token-file>.used`（FileChannel.force(true) + 父目录 fsync 尽力而为）；已存在的 `.used` 文件读取失败时激活 fail-closed（不当作空集合），standby 重启后在 TTL 内重放同一 token 会被拒绝（`reason=replayed_nonce`）。通过后输出 `LOOM_STANDBY_ACTIVATION_ACCEPTED`/`LOOM_STANDBY_ACTIVATED`，随后走正常恢复/启动路径；非法/过期/节点或 owner/unit 不匹配/重放输出 `LOOM_STANDBY_ACTIVATION_REJECTED reason=...` 并把 token 移走（`.rejected-<millis>`），不激活。token 只负责开门：placement/epoch 授权仍由既有 acquire/ForceHandoff/恢复路径强制，非 owner fail-closed。
- `loom.standby-unit`（默认 `main-region`）须匹配 token 的 `unit`；`loom.standby-wait-timeout-millis`（默认 0=等待至激活/进程停止；最大 86400000）超时输出 `LOOM_STANDBY_TIMEOUT` 并失败；`loom.standby-wait-log-interval-millis`（默认 30000）周期输出 `LOOM_STANDBY_WAITING`。`loom.standby-activation-file` 必须在真实世界目录（`LevelStorageAccess.getLevelPath(ROOT)`，解析 symlink）之外（启动时校验）。激活后若在 `LoomGameplayAdmission` 完成前退出，JVM shutdown hook 输出 `LOOM_STANDBY_ACTIVATION_FAILED stage=post_main exit_before_ready=true`。
- 激活后任一步恢复失败输出 `LOOM_STANDBY_ACTIVATION_FAILED stage=main_restore` 并抛出（非零退出），不回退本地 tick/写。该门尚非认证 agent 协议，原型由验收 harness/操作员写 token；负向用例（激活前零 authority/零写入、stale/重复/双 standby、分区、回滚、final9 顺序、strict SavedData/E1）见 `logs/m3-fast-failover-design.md`。


### 签名的 standby 激活 token（Phase 2b，可选）

- `loom.standby-require-signature: true` 时拒绝无签名 `protocol_version=1` token（`reason=signature_required`）。
- `loom.standby-trust-keys` 配置 `key_id=<base64 原始 32 字节 Ed25519 公钥>`；签名 `protocol_version=2` token 携带 `coordinator_node_id`、`placement_revision`、`authority_epoch`、`key_id`、`signature`（hex Ed25519，签名内容为 `loom-standby-activation-v2` + 固定字段顺序）。门对缺失/不可信 token 报 `signature_key_unknown`、`signature_invalid`、`coordinator_node_id`、`coordinator_mismatch`（配置 `loom.standby-coordinator-id` 时）、`placement_revision`、`authority_epoch`。
- 签名 v2 token 会持久化 `<token>.state`（`generation`/`epoch`/`placement_revision`/`coordinator_node_id`/`nonce`），拒绝 `stale_generation`（`placement_generation <= last`）与 `stale_epoch`（`authority_epoch < last`）；state 不可读/损坏 fail-closed 启动失败。无签名 v1 token 保持原型语义（TTL、used nonce、claim/consume），不做 state 单调性检查。
- `expected_lease_epoch` 仍为 advisory（supervisor 写 0）；激活后 authority 的 Acquire/ForceHandoff/WorldStore/WorldData 仍强制 placement/lease/epoch。签名绑定 coordinator 授权的 placement_revision/generation；coordinator/authority 只读校验 RPC 属于后续 Phase 2b 步骤。
- 默认/信任边界：`standby-require-signature` 默认 `false`（接受无签名 v1 原型 token）；`standby-coordinator-id` 为空时接受任意签名 coordinator 值；`<token>.state` 是 world 外的本地耐久/单调性文件，不是抵御同用户写者的安全边界（签名防伪造，state 防旧 token 重放）。`authority_epoch` 目前为 `0`、`placement_revision` 未在本地与 coordinator metadata 比对，不应视为 authority 已验证值；旧门对签名 v2 token 报 `protocol_version`。

## 限制

这还**不是分布式世界实现**。它不会持续复制在线区块、实体、方块实体、玩家、批量 SavedData 或插件状态；可选的 WorldData 切片覆盖全局 `level.dat`，以及显式开启后的固定 SavedData allowlist（每文件独立，不是跨文件原子）。两个 JVM 在不相交 Region 上 tick，不代表独立世界目录已经成为共享 world-store。两个 JVM 不得并发 tick 同一 Region 或重叠 tick 足迹，也不提供跨 Region 一致性。所有权清理可能等待受 RPC 超时约束的活动 commit；本原型不保证中断时的 tick 延迟或生产 watchdog 行为。

SavedData 发布队列默认值按内置 allowlist 设定：`world-data-max-pending-publishes: 64` 覆盖三个维度下的 5 个全局文件加 12 个每维度文件（41 个 key）。`world-data-max-pending-bytes: 67108864` 是排队异步 payload 的内存安全上限（41 个文件平均约 1.5 MiB）；超过任一上限的异步快照会被拒绝、重新标脏并由下一次 flush 发布，而 `flush=true` 快照会越过这两个上限并被优先处理，因此 `/save-all flush` 与停服不会被满的异步队列拒绝。单个 SavedData 文件超过 16 MiB 无法发布（保持脏并让 flush 失败）；请将其移出 allowlist 或减小体积。

tick 探针仅用于隔离测试，在公网或生产服务端必须保持关闭。

## 验证

Loom 仓库的 Go 与 Java 集成测试覆盖租约获取、续租、释放、epoch fencing、并发写入和控制面交接状态。ShreddedPaper 冒烟测试在临时世界中启动真实 paperclip，执行一次使用九份租约的真实 Region tick，停止 sidecar，并验证下一次 tick 失败且没有虚假完成通知。

Issue #2 的继承 registry 初始化失败已在测试 bootstrap 边界修复。完整继承测试和 Loom 测试现在会一起执行，不再停在旧 `max_health` 级联异常；证据见下文“测试基线恢复”。历史 CI 记录仍可能提到此前的 107 项失败。

### 真实玩家普通玩法验证证据（2026-12-14）

最终验收使用 Loom `1bfe79d77ab6717fb6a4fc3236161b016be44f39`、paperclip SHA-256 `6aa6aed44b57c0d6284805376a8829baaccae8ddfd2b735abf13c5d80ca877a2`，以及与 paperclip 匹配的原版 jar SHA-256 `d052f14d7a173734fba553711e5b570162e2f2a313267ee31a21b975a679be64`。两个 sidecar 均通过带认证的 acquire/renew/release preflight。随后 A、B 分别在 `Done (` 前完成 Overworld Region `100,100` 和 `104,100` 的 epoch-1 准入。

两个独立 TCP 客户端完成 login、configuration、PLAY、传送确认和玩家加载完成通知，再通过真实移动及创造模式物品栏/物品使用数据包放置金块。A 为 `LoomGameplayA`（`8d7b5c01-dfa4-36a8-9e83-51780610b3ff`），目标 `12806,101,12806`；B 为 `LoomGameplayB`（`5868c968-aaae-380b-9b2d-d361c25bffcd`），目标 `13318,101,12806`。两名玩家在线时执行普通 `save-all flush`，随后正常断开。

只读磁盘审计在线及正常停服后均通过。A 的 play_time 分别为 107 和 370，B 分别为 149 和 402。玩家 NBT 位置与金块物品栏、精确目标方块状态和统计全部匹配。日志中没有授权失败、stale discard、closed/unfenced write、off-main 错误、tick 探针或 WorldStore 探针/自动保存。全部一次性进程和临时目录均已清理。

另一项单 JVM 跨界验收使用一名真实 TCP 玩家，从 `12926.5,101,12804.5` 移动到 `12930,101,12806`。观察插件报告 membership 从 `100,100` 到 `101,100`，`fromCount=0`、`toCount=1`，两个 Region 都是 `node-a` 的 epoch-1 LEADER。玩家 NBT Pos 属于 `101,100`，chunk `808,800` 的目标位置精确为金块，play_time 从在线 107 增长到正常停服后的 1470。主动断开后恰好一条 quit 记录匹配玩家 UUID 与目标 Region，并证明源、目标 Region 均无该玩家。没有位置纠正、反向或重复 membership、transfer、ownership 失败或其他禁止的 tick/存储状态。

两项最终玩法验收在同一主机上顺序运行，未放宽正式租约或 RPC 截止时间。最终完整 Java 回归通过 **10,394 个服务端测试（22 个跳过），零失败、零错误**；Loom 聚焦套件通过 **102 项测试**。35 项验收工具回归通过，覆盖严格 quit 证据和 launcher 退出后的进程组清理。Loom 的 Go race 全套测试和 vet 通过，region-client 通过 23 项测试。该证据只覆盖受限的双玩家普通 tick/保存切片和同一 JVM 相邻跨界切片，不证明玩家迁移、已复制的共享 world-store、跨 Region 一致性、生产性能、公网能力或自动 failover。

### 真实玩家 A→B 会话交接验证证据（2026-12-14）

受限的 `loom.player-migration-enabled` 实验只交接玩家会话，不搬迁 Region。它要求同步玩家保存、仅授权操作者使用的回环命令、Overworld 源 Region `100,100`，以及已由 B 完整持有并正常 tick 3×3 足迹的目标 Region `104,100`。源重生点重置为 B 的默认出生点；载具和非空末影珍珠引用会被拒绝。该实验不提供生产认证、自动 failover、共享 world-store 或任意 Region 迁移。

使用 Java 25 或更新版本在一次性世界运行验收：

```bash
python3 -I scripts/test_real_player_migration.py --vanilla-jar /path/to/mojang_26.3.jar /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

脚本启用 coordinator 的独立玩家会话存储和两个 sidecar 代理。一个真实客户端进程 `LoomMigrateA`（`333126e9-7d55-3df5-bdc9-317937ed5bb8`）先在 A 放置金块，在源冻结和 `SEALED` 期间保持连接，再以 TRANSFER intent 跟随原版 transfer 到 B。B 校验原始快照，映射世界 UUID 和目的地，恢复全部三个玩家文件并报告 `TARGET_READY`，随后准入已提交的会话。同一客户端进程在 B 放置第二个金块。没有转移任何 Region ownership。

play_time 从 A 的 107 增长到 B 在线的 2397 和 B 停服后的 2765。B 的位置、金块物品栏、统计和精确第二个方块在在线及停服后审计中均通过，A 没有第二个方块。A 的 playerdata、stats、advancements 在迁移后与停服后逐字节一致。完整顺序为 `SEALED → TARGET_READY → COMMITTED → TRANSFER → ADMITTED`，只有一个 UUID，没有普通登录或客户端重启。全部一次性进程、世界和临时文件均已清理。

验收使用 Loom `e25d9969101b5961c8163ad1b8c53ec0f24b1294`，paperclip SHA-256 为 `3bb5cd938ae4995fc1a6ac95b05a45d0d9bba33d9ead374a0d197c6b370233db`。完整 Loom 套件通过 **149 项测试，零失败、零错误、零跳过**。36 项既有 harness 回归和 67 项迁移反伪装/顺序回归通过。Loom 的 Go race、vet 和 31 项 Java bridge 测试通过。最终构建也通过普通双 JVM 玩法验收。该证据只覆盖同一主机、离线模式、双 JVM 玩家会话交接，不证明物理多机可用性、生产认证、无缝 HA 或共享世界。

### 启动恢复验证证据（2026-12-11）

启动 runner 使用三个一次性维度和仅回环身份。A 在三个维度均报告 `LOOM_WORLDSTORE_STARTUP_MISSING`，在 `Done (` 前达到 `LOOM_WORLDSTORE_STARTUP_COMPLETE targets=3`，并写入 epoch 1/sequence 1。B 在 A 的租约排空前启动，等待 drain 后在每个维度以 epoch 2 恢复 v1，再写入 sequence 2。fresh A 在 epoch 3 恢复 v2；同一本地世界重启得到 `reused=true`，没有 `COMMITTED` 记录。每个恢复维度的 Region 文件均恰好有 64 个占用槽位。

分叉和部分目标均以退出码 70 和 `LOOM_WORLDSTORE_STARTUP_FAILED` 拒绝，无 `Done`、无提交，目标 `.mca` 哈希不变。payload 与截断数据库副本被主存储完整性检查拒绝。authority 不可用时，Java 以 5000 ms 恢复预算启动失败并退出 70，无 `Done`；这些明确记为 authority 不可用，不声称观察到 RPC `DATA_LOSS`。最终 runner 报告 `PASS`，并清理所有进程和临时目录。

最终完整 Java 回归通过 **10,362 个服务端测试（22 个跳过）和 22 个客户端测试，零失败、零错误**。Loom 聚焦套件通过 **70 项测试，零失败、零错误、零跳过**，覆盖递归乘客元数据、属性 map 顺序、异常 Anvil 输入和启动策略。验收 paperclip SHA-256：`860631b63d4ffa4e3be59b008053a77bbf36d3f7061c44f366d6be0dbe261d85`。

### WorldStore 单区块崩溃恢复（2026-12-11）

本地 Paperclip 构建通过双 JVM WorldStore 脚本。A 在 epoch 1 保存石头（序号 1），再保存金块（序号 2）。强制结束 A 和主存储后，主存储重开同一日志。B 开始时没有目标 Region 文件，取得 epoch 2，两次都验证恢复了金块，来源均为 epoch 1、序号 2。B 正常关闭，脚本删除一次性世界。该证据只覆盖显式单区块探针，不覆盖普通自动保存或全世界恢复。

### Registry 与测试基线恢复（2026-12-11）

测试 bootstrap 现在会在 Minecraft bootstrap 前初始化完整的 ShreddedPaper 默认配置，避免首次 registry 加载中断后级联出未绑定的 `max_health` holder。`PaperTestPlugin` 为同步依赖处理提供合法的旧版插件描述；没有服务器时，`TickThread.isShutdownThread()` 返回 false，不再解引用 null。这些修改保持生产行为不变，同时让继承测试真正执行自己的断言。

重建并应用正式补丁后，`:loom-control:test` 与 `:shreddedpaper-server:test` 一起通过：**服务端 10,349 项测试，0 失败、0 错误、22 跳过；客户端 22 项测试，0 失败、0 错误**。`createPaperclipJar` 也已通过，验证 paperclip 的 SHA-256 为 `1787b587587f31740f0fbc601573f8e0da6ac5d5f284a5e889e10496c7886c47`。协议子模块包含 Loom #23 的 pending-future 竞态修复，该修复已通过独立 CI 和 100 次目标重复测试。

### 完整 Region 自动恢复证据（2026-12-11）

本地 Java 25 验收使用的 paperclip SHA-256 为 `ec40554ec3f026a50f84296c3b600f9514bbf864fb4e61d0645350fb93540a5c`。Loom 的 `go test -race ./...`、`go vet ./...` 和三个命令构建均通过；Java 桥接 21 项测试、ShreddedPaper 57 项 Loom 专项测试通过。旧单区块双 JVM 崩溃脚本也在该 paperclip 上通过。

整区脚本中，A 自动提交 epoch 1、序号 1。主存储被强制停止并在相同认证 loopback 端点重启后，两次使用相同 operation ID、前序和原始 payload 的显式 RPC replay 都返回序号 1。B 取得 epoch 2，两次恢复全部 64 个区块，并验证唯一命名实体、含 diamond 的箱子和 HOME POI。第一次恢复写入快照，重复恢复报告 `reused=True`；Overworld `.mca` 头部恰好包含预期的 64 个占用槽位。A 的 epoch-1 写入被 `FAILED_PRECONDITION` 拒绝，序号没有前进。

随后 B 自动提交 epoch 2、序号 2。审计前停止自动 admission，随后强制结束 B，没有额外序号。全新恢复 JVM 取得 epoch 3，两次恢复序号 2，均包含 64 个区块和相同 fixture 校验，没有追加快照。最终审计只有 A={1}、B={2}。字节损坏的 payload 副本和截断数据库副本都在主存储启动时被拒绝，没有成功恢复记录。全部 JVM、sidecar 和主进程均被回收，临时目录已删除。

该证据只覆盖一次性 loopback 世界中的显式周期快照试验，不证明连续 WAL、换 epoch 后的丢失回执解析、玩家/插件迁移、公网/NAT、自动 failover、生产性能或零 RPO/RTO。

### 在线不相交 tick 证据（2026-12-10）

干净 runner 构建 [48572305237](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48572305237) 完成 Apply Patches、Build 和 paperclip 上传，对应提交 `80f3cd9`。继承测试报告 147 项、107 项已知 registry 初始化失败，Loom 专项没有失败。验收 paperclip 的 SHA-256 为 `a78da4942094ba89559e41908f11e9668052f7a0f48f472b6e4bbe7c2f788898`。

完整 `scripts/test-online-region-ticks.sh` 在不相交 Region `100,100` 和 `104,100` 上匹配了 24 对真实 admission 后 tick，并用双进程 barrier 证明重叠。两个节点都延长租约且保持 epoch 1。竞争 Region 在加载/启动前被拒绝，未分配 Region 没有使区块系统崩溃。sidecar 和 coordinator 中断后，区块 832,800 与 800,800 的真实 queued-epoch Moonrise 写入返回 `AUTHORIZATION_FAILED/REGION_CLOSED`，没有磁盘标记、stale 指标增长或 `authorization_lease_expired=false` 误用；也未发现主线程调度错误或中断前 epoch-0 closed 写入。清理返回 0，进程和临时文件均已删除。

这些只是不相交足迹的 loopback 证据，不证明共享 world-store、同 Region 并发、跨 Region 一致性、公网/NAT、生产性能或自动 failover。

### Checkpoint 证据（2026-12-09）

干净 runner 构建 [48215958605](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48215958605) 完成 Apply Patches、Java 编译和 paperclip 打包。继承测试报告 113 项、107 项已知 `minecraft:max_health` registry 初始化失败；打包作为独立成功步骤记录，没有隐藏测试失败。

两次独立 `scripts/test-checkpoint-probe.sh` 均在全新一次性世界得到：

```text
LOOM_CHECKPOINT_RESTORED world=minecraft:overworld region=RegionPos[100, 100] chunks=64 epoch=2 fixture=verified staleWritesDiscarded=1
```

运行验证了箱子/方块状态与内容、命名实体、POI、稳定区块数据、实体身份集合，以及真实 Moonrise commit 边界对旧 epoch 写入的拒绝。这只是单 JVM 隔离世界证据，不是跨 JVM 交接或生产就绪证明。

### 有序双 JVM 证据（2026-12-10）

干净 runner 构建 [48399501593](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48399501593) 完成 Apply Patches、Build 和 paperclip 上传，对应提交 `f55dcb8`。继承测试报告 114 项、107 项已知 registry 初始化失败；`loom-control` 测试运行，但继承套件不算通过。

多次独立普通运行均完成完整交接。最终固定种子运行报告 `chunks=64`、`fixture_verified=true`、`commit_outcome=COMMITTED` 和 `commit_marker_present=true`，随后出现 `LOOM_MIGRATION_COMPLETE`、`epoch=2 owner=node-b`。退役源端报告 `LOOM_MIGRATION_STALE_PROBE`、`STALE_DISCARDED` 和 `marker_absent=true`。coordinator 停止后，目标真实写入返回 `AUTHORIZATION_FAILED`、`marker_absent=true` 和 `authorization_lease_expired=false`。

最终 `--corrupt-checkpoint` 运行修改源 payload，使 SHA-256 不再匹配元数据。目标以 `DATA_LOSS` 拒绝；源端因为没有目标回执不能完成，旧 epoch 授权也按 stale 拒绝。真实标记源写入被 stale-discard，未落盘，也没有恢复、完成、回执或成功写入记录。

随后使用 `85a859b` paperclip 的回归重复 A→B→A→B。计划依次前进到 epoch 2、3、4，owner 交替；每个目标都恢复 64 个区块、`fixture_verified=true` 和真实 `COMMITTED` 标记，checkpoint 校验和匹配，每个退役源端都出现 `STALE_DISCARDED` 且没有标记。独立损坏回归再次得到 `DATA_LOSS`、无恢复回执、无源端完成，并拒绝真实旧源写入。

这些测试使用相同固定种子的独立临时世界模拟一个共享世界，并使用独立端口、二进制和 checkpoint 目录，退出时清理进程与临时文件。证据不覆盖公网 NAT、连续复制、玩家/插件状态迁移、自动 failover、零 RPO/RTO 或生产就绪。

### 玩家数据恢复安全与运维说明（2026-12-21）

复制玩家数据在跳过恢复前会校验本地 applied marker 与实际三文件（`players/data/<uuid>.dat`、stats、advancements）。marker（`world/players/data/.loom-player-replication/<uuid>.properties`）记录 `version`、`checksum`、`sourceNodeId`、`statsPresent`、`advancementsPresent`、`pending`。保存捕获新本地文件时先写 `pending=true` marker，authority `PutPlayerData` 成功后才替换为已发布 marker；`pendingMarkerIsNewer` 防止较旧的 in-flight publish 覆盖较新的 pending 捕获。pending marker 记录真实 authority base 版本（`knownVersion`，新玩家可以为 `0`），不再伪造成 `1`；`inspectMarker` 仅对 pending marker 允许版本 `0`。登录时远端版本不高于 pending base（含 authority 仍停留在该 base 的 normal 崩溃窗口）→ `SKIP_PENDING_LOCAL_AHEAD`；远端严格更新且 checksum 相同 → 更新 marker；远端严格更新且 checksum 不同（例如 base `0` 对另一 owner 已发布的 v1）→ `LOCAL_PENDING_CONFLICT` fail-closed。

`loom:` 下新增/更新的配置：

- `player-data-restore-fallback-enabled` 默认 `false`（生产 fail-closed）。仅显式开启时，可识别的明确损坏快照（decode/checksum/size 失败）才会 quarantine 并降级到 authority 上一版、保留的本地文件或新玩家状态；权限/fence/owner 变化、不支持的 record/snapshot 格式、stale owner 一律 fail-closed。
- `player-data-backup-retention` 默认 `5`（钳制 1-50）；新备份/quarantine 记录产生后按上限清理旧的按玩家 `.loom-player-backups` 目录与 `.loom-player-quarantine` 记录，删除失败会计数并记录日志。

恢复语义：`restoreFallback` 在每次 fallback 准入前重新校验当前 ACTIVE session owner/epoch（`handleInvalidRemoteSnapshot` 同时校验 `Query` 与 `QueryPlayerData` 的 current owner/epoch/state）。`GetPreviousPlayerData` 只对 `NOT_FOUND` 降级；`FAILED_PRECONDITION`、`PERMISSION_DENIED`、`ABORTED`、`UNAUTHENTICATED`、`INVALID_ARGUMENT`、`INTERNAL`、传输/客户端校验错误一律 fail-closed。本地 VALID marker 版本不低于 remote/previous 时优先保留本地；pending marker 在远端不高于其 base 时保留本地，远端严格更新且 checksum 相同才更新 marker，远端严格更新且内容不同（含 base 0 对 remote v1）则 fail-closed 交给运维。客户端校验异常路径也会先用 authority metadata 调 `decideRestore`，invalid/pending 本地冲突不会被 previous/local fallback 覆盖；previous 快照若格式版本/flags 不支持则 fail-closed。复制登录恢复还会按源 `Dimension` 匹配目标节点的对应 level（overworld/nether/end/自定义标识符）并重映射玩家 NBT 的 `Dimension`、`world`、`WorldUUIDMost`/`WorldUUIDLeast`；保存的 position/rotation、stats、advancements、inventory 保持不变。目标维度缺失、源结构无效、`RootVehicle` 或非空 `ender_pearls` 会 fail-closed，不走 previous/local fallback；源与目标世界身份已一致时按原始快照字节恢复。由于重映射后的本地 NBT 与 authority 快照 checksum 不同，marker 的 `checksum` 保留 authority 语义，另用可选 `localChecksum` 校验本地文件；旧 marker 的 `localChecksum` 默认等于 `checksum`。marker 无效且版本不低于 remote 时按“本地较新或损坏”保留本地并 fail-closed，绝不被旧 remote 覆盖。

运维/升级步骤：

1. 变更节点或规则前先备份 `world/players/data`（含 `.loom-player-replication`、`.loom-player-backups`、`.loom-player-quarantine`）。
2. ShreddedPaper/Loom 组件需同版本升级；不含 `pending`/presence 字段的旧 marker 仍通过 checksum 兼容。旧 `format 1` authority 记录仍按 Loom 升级 runbook 处理，本改动不迁移它们。
3. 登录被 `LOCAL_AHEAD_OR_CORRUPT`、`LOCAL_PENDING_CONFLICT`、`LOCAL_CONFLICT` 阻止时：停止节点，检查 quarantine/备份/本地文件，决定保留本地、恢复备份或恢复 authority 上一版；不要盲目删除 marker。
4. 默认 `player-data-restore-fallback-enabled: false` 是安全生产姿态。仅在受控恢复窗口显式开启；`local_preserved`/`fresh_start` 可能携带较旧或空进度，下一次保存会以 CAS 更新 authority 记录。`fresh_start` 会先备份并清理孤立 stats/advancements/`.dat_old`。
5. `local_preserved` 准入前会验证本地 `.dat`（及可选 stats/advancements）可读；不可读时 fail-closed 交运维处理。
6. quarantine 先提交 companion `.properties` 再提交 `.snapshot`，无 snapshot 的孤立 properties 会在裁剪时清理；本切片中备份/quarantine 仍位于 `world/players/data` 下，不能替代世界备份。

## Join warmup（t49）

`loom.join-warmup-enabled`（默认 `false`，需显式开启做 A/B）、`loom.join-warmup-radius`（默认 `2`，0..4）与 `loom.join-warmup-worlds`（默认仅 `minecraft:overworld`）在 gameplay admission/READY 之后异步给每个本节点 admitted 的 spawn Region 的 spawn 区块加 `PLAYER_SPAWN` ticket（与首个玩家登录时 PrepareSpawnTask 使用的 ticket 同类；半径 2=5×5=25 chunks/target），把首个玩家 join 的区块加载成本前移到等入口流量期间；只对 admitted targets（且配置维度）操作（不会加载非 owned Region），不阻塞 READY。`LOOM_JOIN_WARMUP_DONE loaded/chunks/waited_ms/completed/reason` 报告预热完成度（最多等 15s，不失败）；玩家远离这些 spawn 区块时不会被预热（后续可按玩家位置/快照再扩展）。日志：`LOOM_JOIN_WARMUP_SCHEDULED/TICKET/TICKETS/FAILED/SKIPPED/DONE`；另 `LOOM_PLAYER_DATA_RESTORE_TIMING player=... total_ms=... lock_wait_ms=...` 提供 restore 亚秒分段。
