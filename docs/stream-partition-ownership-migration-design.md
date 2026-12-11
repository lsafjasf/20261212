# 流式分区所有权目录在线迁移至新协调集群技术设计

文档状态：评审稿  
适用规模：1,000,000 个流式分区  
关键词：所有权目录、协调集群迁移、单写者、Fencing Epoch、滚动切换、心跳预算、带宽压缩

## 1. 背景与验收口径

### 1.1 背景

流式系统的分区所有权目录保存 `(stream, partition)` 到当前写入者、租约、代际和路由版本的映射。它是写入路由、心跳续约和故障接管的控制面事实来源。旧协调集群 `C0` 需要在线退役，新协调集群 `C1` 接管目录服务；迁移期间业务写入不中断，且每个分区在切换窗口内必须始终有且仅有一个被授权的写入者。

本设计把“目录数据搬迁”和“所有权权威切换”拆成两条流水线：

- **数据搬迁流水线**：提前、并行、可重试地把稳定所有权绑定复制到 `C1`，并持续追平增量。
- **权威切换流水线**：按小批次执行栅栏、尾部追平、带 epoch 的原子 CAS 和路由收敛；每批都有 9 秒硬预算和回滚路径。

### 1.2 范围与非目标

**范围内**

- 百万级分区所有权记录从旧协调集群在线迁移到新协调集群。
- 切换期间杜绝双写主和无主状态，并提供可审计、可检测的证据链。
- 心跳路径在迁移压力下保持 p99 ≤ 120 ms。
- 全量迁移在 12 分钟内完成，迁移带宽相对基线降低到 ≤ 55%。
- 迁移失败、协调器切换、网络分区、陈旧路由和故障注入下的回滚与恢复。

**非目标**

- 不迁移流式分区的日志数据、副本或存储文件；所有权目录只记录写入者与路由关系。
- 不改变分区内部的写入协议、事务语义和消息顺序；若当前实现把 leader 也记录在所有权项中，本设计提供同一套 fence 协议承载 leader 交接。
- 不在迁移窗口内执行常规负载均衡或自动 rebalance；迁移调度器是窗口内唯一的所有权变更发起者。

### 1.3 指标口径

| 编号 | 指标 | 验收门槛 | 统计口径 |
| --- | --- | --- | --- |
| S1 | 双写主事件 | `0` | 同一 `partition_id` 在同一 epoch 或不同陈旧 epoch 下，被两个写入者同时成功提交写路径；由写网关 fence 日志、目录审计和随机注入探针联合判定 |
| S2 | 无人负责窗口 | `0` | 任一时点不存在唯一 `authority_cluster + active_writer + epoch`，或路由解析返回无属主且未进入明确的可重试栅栏状态 |
| S3 | 单分区切换耗时 | 硬上限 `≤ 9,000 ms` | 从该分区所属批次持久化 `SwitchStarted` 到新权威提交且路由版本可被探针读到；目标 p99 ≤ 4,500 ms，p999 ≤ 7,800 ms |
| S4 | 百万分区迁移完成时间 | `≤ 720 s` | 从迁移作业进入 `RUNNING` 到最后一个分区 `RECONCILED`；包含快照、增量、切换、校验和可恢复重试 |
| S5 | 心跳延迟 | p99 `≤ 120 ms` | 写入者到协调集群的聚合心跳 RPC 端到端延迟；在完整迁移压力和故障注入期间按 1 分钟窗口统计 |
| S6 | 迁移带宽比 | `≤ 0.55` | `B_mig / B_baseline`，两端使用相同百万分区 trace、相同变化率和统计窗口；分子包含快照、增量、校验、重试和协议开销 |
| S7 | 所有权对账差异 | `0` | 切换后新旧目录、迁移日志、路由注册表和写网关 fence 水位的分区级哈希/版本对账 |

S1、S2、S7 是零容忍正确性指标；S3–S6 是容量与性能门禁。任何一项在正式灰度中越线，调度器必须自动降速、暂停或回滚对应批次，而不是带着违规继续推进。

## 2. 核心模型与正确性不变量

### 2.1 逻辑实体

```text
PartitionID        流式分区全局唯一标识，例如 stream_id + partition_index
OwnershipBinding   稳定所有权绑定：分区、写入者、协调集群、epoch、route_version
LeaseState         易变租约：node_id、lease_deadline、last_heartbeat、heartbeat_seq
FenceToken         (partition_id, epoch, writer_id, lease_id)，写请求必须携带
DirectoryShard     目录分片，按 hash(PartitionID) 固定映射，是复制和调度单位
MigrationTicket    一批分区的切换票据，含 batch_id、deadline、expected_version、evidence
RouteVersion       单调递增路由版本，客户端据此判断缓存是否过期
RangeDigest        一段分区记录的 count、max_version、Merkle/CRC 摘要，用于增量对账
```

稳定绑定与易变租约必须分表或分键存储。`epoch`、`owner_writer_id`、`authority_cluster` 和 `route_version` 只在权威切换时改变；心跳只更新租约存活时间，不进入跨集群全量迁移流。

### 2.2 所有权状态机

```text
ACTIVE_OLD
   │ 后台复制开始，权威仍在 C0
   ▼
SYNCING
   │ 快照与增量追平，RangeDigest 校验通过
   ▼
READY_TO_SWITCH
   │ 创建 MigrationTicket，进入 9 秒临界区
   ▼
FENCING_OLD ── 预算/校验失败 ──▶ ABORTING ──▶ ACTIVE_OLD
   │ 旧 epoch 被 fence，在途写排空或被拒绝后重试
   ▼
COMMITTING_NEW
   │ 目录 CAS 原子提交 epoch+1 与 authority=C1
   ▼
ACTIVE_NEW
   │ 即时读回、路由收敛、双端对账
   ▼
RECONCILED ── 观察期与反向同步完成 ──▶ RELEASED_OLD
```

`FENCING_OLD` 期间旧记录仍显式表示 `authority_cluster=C0` 和当前旧写入者；系统不是“无主”，而是处于有明确截止时间的交接栅栏。只有 `COMMITTING_NEW` 的单次 CAS 成功后，权威才切换到 `C1`。若提交前失败，票据幂等中止并回到 `ACTIVE_OLD`；若提交后失败，则走带新 epoch 的反向切换或新集群副本接管，不允许把权威字段清空。

### 2.3 必须由服务端强制的不变量

- **I1 单权威**：任一已提交时刻，每个 `PartitionID` 在逻辑目录中恰好有一个 `authority_cluster` 和一个 `active_writer_id`。新集群的预复制数据位于 `staging` 命名空间，提交前不对路由可见。
- **I2 纪元单调**：每次成功切换使 `epoch` 至少增加 1；目录 CAS 条件为 `expected_version == current_version` 且 `new_epoch > current_epoch`。
- **I3 陈旧写入被围栏**：写网关和分区写入端点持久化每个分区见过的最大 fence epoch；`token.epoch < max_seen_epoch` 的写请求一律返回 `FencedError`，不落到日志。
- **I4 路由不双扇出**：SDK 和网关只解析并访问一个权威绑定；迁移期间不存在“同时写旧新两端”的应用层双写。需要补偿时由迁移流水线内部完成，且对业务写路径透明。
- **I5 票据幂等**：同一 `batch_id` 的重复激活、重试和 worker 恢复只产生一次状态推进；所有 RPC 携带票据 ID 和目标版本。
- **I6 故障可恢复**：协调器、worker 或网络中断后，新 leader 从持久化 Migration Journal 恢复；处于中间态的批次只能继续完成、安全中止或反向回滚，不能停留在无票据属主的状态。

## 3. 总体架构

### 3.1 组件与数据流

```text
流式 Writer / Partition Leader / 路由 SDK
        │  路由解析、聚合心跳、携带 FenceToken 的写请求
        ▼
┌────────────────────────────┐      ┌────────────────────────────┐
│ 旧协调集群 C0              │      │ 新协调集群 C1              │
│ Directory API / Shard      │      │ Directory API / Shard      │
│ Lease Manager（内存+WAL）  │      │ Lease Manager（内存+WAL）  │
│ Route Push                 │      │ Route Push                 │
└──────────────┬─────────────┘      └──────────────▲─────────────┘
               │                                    │
               │ 稳定绑定快照 / Delta Log / RangeDigest
               ▼                                    │
        ┌──────────────────────────────────────────┴─────────┐
        │ Migration Orchestrator（HA Raft + Migration Journal）│
        │ Scheduler / Batch Planner / Deadline Guard / Auditor │
        └───────┬───────────────────────────────┬──────────────┘
                │ 领取批次、状态机指令           │ 证据与对账
                ▼                               ▼
        Migration Workers（C0/C1 双侧）   Reconciler / Invariant Scanner
```

### 3.2 组件职责

- **Directory Shard**：按 `hash(partition_id) mod 512` 分片，每片平均约 1,953 个分区记录。分片提供强一致 CAS、版本号、批量读和变更日志；旧片在切换前继续服务，新片先以 staging 副本接收数据。
- **Directory API**：提供 `ResolveOwnership`、`Heartbeat`、`CommitOwnership`、`ApplyMigrationDelta` 等接口。读路径默认走分片 leader；对账和快照优先走 follower 或只读副本，避免挤占在线心跳。
- **Lease Manager**：维护写入者节点与分区租约。心跳按节点聚合，租约过期判定使用服务端单调时钟；心跳更新不触发跨集群复制。
- **Route Push / SDK**：服务端在权威版本提交后通过长连接推送 `RouteVersion`；SDK 同时保留短 TTL 本地缓存和主动重解析。收到 `FencedError` 或 `RouteChanged` 时立即刷新，而不是等待 TTL。
- **Migration Orchestrator（MO）**：无状态调度逻辑 + 高可用持久化日志。它负责生成批次、并发 lane、速率限制、截止时间、准入门禁和回滚决策；MO 本身不代理写流量。
- **Migration Worker**：执行快照切片、增量应用、校验、栅栏 RPC 和切换证据上报。Worker 无领导状态，可被任意替换；任务领取采用 `(job_id, batch_id, attempt)` 幂等键。
- **Reconciler**：持续比对 MO Journal、C0/C1 目录、Route Push 版本和写网关 fence 水位；发现 S1/S2/S7 类异常立即产生 critical 告警并冻结后续批次。

### 3.3 为什么不需要应用层双写

业务写路径只解析一个权威绑定，不向 C0 和 C1 双写所有权，也不合并两个目录结果。迁移流水线中的“双端数据都有副本”只发生在控制面复制阶段：C1 数据处于 staging，路由不可见；切换提交后 C0 记录进入 `RETIRED`，写路由只认 C1。

最终安全性由三层闸门组成：

1. **路由层**：同一分区的已提交目录只有一个 `authority_cluster`。
2. **租约层**：只有当前 epoch 的心跳可以续约，旧 epoch 收到 `StaleFence`。
3. **写路径层**：分区写入端点拒绝低于已见 fence 水位的 token，即使客户端持有陈旧路由缓存也不能成为第二个写入者。

### 3.4 部署与故障域

- `C0` 与 `C1` 位于同一 region 的不同可用区或不同机架，减少 9 秒窗口内的跨地域 RTT；迁移复制链路启用连接复用和批量压缩。
- MO 部署 3 副本 Raft，跨可用区；活动 MO 故障时由 standby 在租约内接管，Journal 已提交的批次不丢失。
- 每个目录分片至少 3 副本；C1 目标分片在切换前完成副本同步、页缓存预热和 RPC 连接预热。
- 迁移流量使用独立 gRPC 线程池、队列和网络 QoS 类别；心跳流量拥有最高优先级，迁移 worker 不得占用心跳所需 CPU/连接预算。

## 4. 后台搬迁与带宽控制

### 4.1 三阶段数据搬迁

1. **基线快照（Snapshot）**：按 512 个目录分片切分，每 1,024 条记录组成一个切片；从 C0 follower/只读副本读取稳定绑定，编码为紧凑二进制并使用 zstd + 跨记录字典压缩。每个切片写入 C1 staging 空间，携带 `slice_id`、`record_count`、`start_key`、`end_key` 和摘要。
2. **增量追平（Delta Log）**：快照开始时同时订阅 C0 目录变更日志。增量事件只包含 `partition_id`、`version`、`changed_mask`、`epoch`、`owner_writer_id`、`authority_cluster` 和 `route_version`；租约心跳字段不进入日志。C1 按版本号幂等应用，乱序事件按版本重排或返回冲突重放。
3. **范围对账（Range Reconcile）**：每 64 或 256 个分区计算 `RangeDigest = hash(count ‖ max_version ‖ sorted(partition_id, version, record_hash))`。新旧两端摘要一致才允许该范围进入切换；不一致时只重传差异切片，不做整表重扫。

快照与增量并行，增量日志保留至少 30 分钟或覆盖整个迁移作业；worker 崩溃后从最后确认的切片和日志 checkpoint 恢复。所有传输都是幂等的：相同 `(slice_id, content_hash)` 直接去重，相同 `(partition_id, version)` 的增量重复应用结果不变。

### 4.2 带宽基线与目标账本

带宽比必须用同一生产 trace 在预发环境回放，不能只靠压缩率估算。容量评审采用以下保守示例模型；实际验收以压测/灰度计量为准。

| 组成 | 朴素基线 `B_base` | 优化后 `B_opt` | 主要手段 |
| --- | ---: | ---: | --- |
| 全量所有权快照 | 1,450 MB | 420 MB | 稳定/易变字段拆分、紧凑二进制、zstd 字典压缩 |
| 切换期增量/变更事件 | 620 MB | 460 MB | 字段掩码、varint epoch、批量合并、只传变化项 |
| 对账、校验、断点续传与重试 | 330 MB | 180 MB | RangeDigest 跳过一致范围、切片级幂等续传 |
| 协议帧、TLS 与调度控制 | 0 MB（计入上方开销） | 120 MB | 长连接、多路复用、批大小调优 |
| **合计** | **2,400 MB** | **1,180 MB** | **比值 49.2%，验收上限 55%（1,320 MB）** |

上表中的绝对字节会随记录平均长度变化，但比值约束不变。正式演练要求连续 3 次全量回放的 `B_mig/B_baseline` 均 ≤ 0.55；若基线包含历史上的全量心跳复制，优化方案还会通过聚合心跳和租约本地化进一步降低分子。

### 4.3 把峰值带宽与总带宽分开治理

- **总字节优化**决定 S6：编码、压缩、增量、摘要跳过和避免复制易变租约。
- **峰值平滑**使用每 lane 令牌桶和分片级自适应限速：以 C0 只读副本 CPU ≤ 65%、网卡利用率 ≤ 70%、心跳 p99 < 100 ms 为红线；触线后迁移降速，恢复后按 10% 阶梯提速。
- 带宽限速只改变迁移完成时间，不允许为了压低瞬时带宽而牺牲 12 分钟 S4；调度器根据剩余时间动态增加 lane 或批大小，使平均吞吐始终满足 `N / 720s ≈ 1,389 partitions/s` 并保留 44% 规划余量。
- 迁移流量与在线心跳使用不同 QoS 队列；在网络拥塞时丢弃/延迟的是迁移批次，心跳和写路由包优先。

### 4.4 切换前准入门禁

每个批次必须同时满足：

- 对应范围快照和增量应用完成，`RangeDigest` 新旧一致，记录数误差为 0。
- 增量日志 lag 对应时间 ≤ 1 s，且待应用事件数 ≤ 10,000；热点分区可单独缩小批次。
- C1 目标分片 leader 健康、三副本同步、本地缓存预热完成。
- 最近 5 分钟心跳 p99 ≤ 100 ms，迁移带宽比预测值 ≤ 0.55。
- 回滚所需的 C0 反向变更日志和旧路由快照可用。

## 5. 单批次切换协议与 9 秒预算

### 5.1 批次划分

- 默认每批 `256` 个分区，且尽量落在同一个目录分片或相邻 key range；热点分区、超大租约列表和高 lag 范围拆成 `16–64` 个分区的小批或单分区批次。
- 同一批内的分区并行执行栅栏和提交，批 wall time 由最慢分区决定；调度器按批次记录每个分区的独立耗时。
- 同时在飞的切换批次默认 `64` 个 lane；这是容量与爆炸半径的平衡点，可根据心跳和 CPU 指标在 `32–96` 间动态调整。

### 5.2 切换时序与预算

| 步骤 | 动作 | 预算上限 | 失败语义 |
| --- | --- | ---: | --- |
| T0 建票 | MO 持久化 `MigrationTicket(batch_id, partitions, deadline=now+9s, expected_versions)`，分配全局唯一 `switch_epoch` | 200 ms | 票据未落盘则不开始，业务仍在 C0 |
| T1 尾差校验 | 对批次做最后一次 RangeDigest 和增量追赶；只允许有界尾部 | 800 ms | 超阈值则本批延后，不进入栅栏 |
| T2 旧端栅栏 | C0 对批次 CAS 到 `FENCING_OLD`，写入票据级 `pending_epoch=e+1`，但已提交 fence epoch 仍为 `e`；停止为旧 epoch 签发新租约 | 500 ms | CAS 冲突则重读版本后重试，超限中止 |
| T3 在途排空 | 通知旧 writer 停止接受新写并刷新在途请求；写网关对超过宽限的旧 token 执行 fence | 2,800 ms | 等待超时后由 fence 强制截断；在途写靠幂等键重试 |
| T4 最终同步 | 将栅栏期间产生的少量绑定/租约变化同步到 C1，并再次校验摘要 | 1,000 ms | 校验失败则回滚到 C0，保留 C1 staging |
| T5 原子提交 | 目录 CAS 把批次权威记录从 C0/旧 epoch 翻到 C1/`e+1`，写入 CommitJournal；这是唯一线性化点 | 500 ms | CAS 失败或票据超时前可安全中止；提交成功即不可逆地进入新权威 |
| T6 新端激活 | C1 加载权威绑定、签发 `e+1` 租约，预热写网关 fence 水位和连接 | 800 ms | 若 T5 前发现 C1 不可用则中止；T5 后由 C1 副本接管或反向回滚 |
| T7 路由收敛 | Route Push 向 SDK/网关发布 `RouteVersion`；探针解析并访问新权威 | 1,000 ms | 未收敛客户端继续用旧缓存，但旧 epoch 已被 fence |
| T8 旧端退役确认 | C0 收到批次提交证据后关闭旧租约、标记 `RETIRED`，返回各阶段证据 | 600 ms | 超时不影响新权威；Reconciler 后续修正 |
| T9 抖动余量与 watchdog | 调度、GC、网络抖动和时钟余量；8.6 s 触发软终止评估，9.0 s 记录硬 SLO | 400 ms | 未完成则按提交前后选择中止或回滚 |

T0–T8 的阶段预算合计 `8,200 ms`，T9 保留 `400 ms` 抖动余量，计划软上限合计 `8,600 ms`；从 T0 建票开始设置 `9,000 ms` 硬 deadline，剩余 `400 ms` 仅用于 watchdog 记账和紧急中止。所有 RPC 使用同一个 deadline context，超时会向下传播；到达 8.6 s 软线后不再启动新阶段，任何阶段都不得发起不受 9 秒约束的人工或长事务操作。

### 5.3 为什么不会出现双写主

切换的线性化点是 T5 的批次级原子 CAS。提交前：

- 逻辑目录的权威字段仍是 C0 和旧 epoch；
- C1 数据只在 staging，路由表不可见；
- 不存在第二个可签发有效租约的权威。

提交后：

- 目录只返回 C1 和 `e+1`；
- C0 的旧 epoch 不再满足 CAS，无法继续续约或修改权威；
- 写网关持久化 fence 水位，旧 writer 携带 `e` 的请求被拒绝；
- 即使客户端缓存了旧路由，它要么在刷新后访问 C1，要么被数据面 fence 拒绝并按幂等键重试。

因此“两个写入者同时成功”需要同时绕过目录 CAS、租约 epoch 和写网关 fence 三层，且每层都有持久化或强一致校验。随机故障测试会故意让旧 writer 在 T5 后继续提交，断言其成功率为 0。

### 5.4 为什么不会出现无人负责

状态机在每个时刻都保留指定属主：

- T0–T2：`ACTIVE_OLD`，C0 负责路由和心跳。
- T2–T5：`FENCING_OLD`，C0 仍是记录中的负责集群，负责排空和返回 `FencedError`；业务新写可收到快速重试信号，但目录不会返回空属主。
- T5 之后：`ACTIVE_NEW`，C1 立即负责。
- 提交后 C1 不可用：其三副本和 MO 故障转移接管；若无法在预算内恢复，执行反向票据把权威以更高 epoch 切回 C0，而不是删除记录。

路由 SDK 对“目录暂时不可用”的处理是继续使用未过期缓存并延长有限退避；对“明确栅栏”的处理是刷新到新属主。只有对账器判定某分区在 Journal 和两端目录中均无有效状态时才告警为 S2；该情况在协议设计中被 CAS 和票据恢复排除，并由不变量扫描作为最后检测。

### 5.5 热点与长尾处理

- 切换前按最近 5 分钟写入 QPS、在途请求数和心跳频次对批次排序；热点分区使用单分区批次和更小排空窗口。
- 排空采用“宽限等待 + fence 截断”，不无限等待慢请求；慢请求结果由业务幂等键去重，客户端在新权威重试。
- 一个批次超过 T3 预算 80% 时，将剩余慢分区拆出；已完成分区可独立提交，避免一个长尾拖垮整批 9 秒。
- 对连续 2 次超时的分区自动降级为低峰切换，并触发容量检查；但不改变单分区 9 秒上限。

## 6. 百万分区 12 分钟调度设计

### 6.1 吞吐核算

硬时限：

```text
N = 1,000,000
T_max = 12 × 60 = 720 s
r_min = N / T_max ≈ 1,389 partitions/s
```

切换调度采用 `64` 个并发 lane、每批 `256` 个分区：

```text
批次数 K = ceil(1,000,000 / 256) = 3,907
每 lane 轮数 R = ceil(3,907 / 64) = 62
最坏切换耗时 = 62 × 9 s = 558 s
```

再预留 `30 s` 作业初始化与预检、`60 s` 尾批读回和最终对账：

```text
T_planned_worst = 30 + 558 + 60 = 648 s ≤ 720 s
余量 = 72 s（10%）
最坏持续吞吐 = 64 × 256 / 9 ≈ 1,820 partitions/s
相对最低要求 1,389 partitions/s 有 31% 余量
```

实际目标按每批 p99 ≤ 4.5 s 编排，稳态吞吐约 `64 × 256 / 4.5 ≈ 3,640 partitions/s`，理想情况下切换阶段约 275 s；12 分钟预算主要用于覆盖后台复制、分片倾斜、重试和最终对账，而不是依赖每批都跑满 9 秒。

### 6.2 流水线与工作窃取

- 复制 lane 与切换 lane 解耦：`128` 个复制 worker 提前处理快照和增量，`64` 个切换 lane 只消费已通过门禁的批次。
- 调度器按 `RangeDigest` 就绪度和分区热度排序，采用工作窃取避免某个慢分片拖住固定 worker。
- 每个批次有独立 deadline 和重试次数；瞬时 RPC 失败执行指数退避但占用同一 lane 的剩余预算，超过两次则拆分或延后。
- 当实测心跳 p99 接近 100 ms、目录 CPU 超过 70% 或带宽比预测超过 0.50 时，自动把切换 lane 从 64 降到 48/32，同时增加复制并行度或缩小批次；恢复后阶梯回升。
- 作业支持暂停和从 `Migration Journal` 续跑；正式 S4 演练中的暂停/恢复计入总时长，生产故障导致的人工中止另行记录，但已完成批次不会重复切换。

### 6.3 资源预算

| 资源 | 规划值 | 保护措施 |
| --- | --- | --- |
| 目录分片 | 512 片，平均 1,953 分区/片 | 按 hash 均匀分布，热点范围自动拆批 |
| 复制 worker | 128，每切片 1,024 条 | 从 follower 读取，切片级并发和限速 |
| 切换 lane | 64，每批 256 分区 | 每批 9 s deadline，单批爆炸半径 ≤ 256 |
| MO Journal | 3 副本 Raft | 票据和状态迁移持久化，leader 故障自动接管 |
| 网络 | 优化后约 1.18 GB 示例模型 | 令牌桶限速、QoS 隔离、压缩和连接复用 |
| 内存 | worker 每切片缓冲 ≤ 8 MiB | 批处理后释放，inflight 字节有全局上限 |

规模验收不是只看单机基准，而是在与生产同构的 1M 分区仿真/预发环境中注入真实目录记录大小、心跳 QPS、网络延迟和故障，连续运行 3 次并取最差完成时间。

## 7. 心跳 p99 ≤ 120 ms 设计

### 7.1 心跳路径预算

| 阶段 | p99 预算 | 说明 |
| --- | ---: | --- |
| 客户端聚合与唤醒 | 5 ms | 一个 Writer 节点聚合其名下全部分区租约 |
| 网络 RTT / TLS 解包 | 25 ms | 同 region 可用区部署，连接预热和 HTTP/2/gRPC 复用 |
| 负载均衡与路由 | 5 ms | 长连接直连分片，避免每次心跳 DNS 和建连 |
| 分片 API 校验与队列 | 15 ms | 独立高优先级线程池，迁移队列不共享 |
| 租约表更新与 WAL 追加 | 25 ms | 内存 sharded map；WAL 批量组提交，不做跨集群复制 |
| 响应序列化与返回 | 10 ms | 只返回续约结果、当前 epoch 和迁移提示 |
| GC、调度与抖动余量 | 15 ms | 堆大小和 GC 目标按心跳峰值调优 |
| **合计** | **100 ms** | 内部目标；120 ms 为硬验收线 |

### 7.2 降低心跳规模和冲突

- **聚合心跳**：一个写入者节点持有多个分区时，使用 `Heartbeat(node_id, leases=[(partition_id, epoch, seq)...])` 单 RPC 续约，而不是每分区一个 RPC。1M 分区若分布在 4,096 个 Writer 节点、每 2 s 心跳一次，常态仅约 2,048 RPC/s。
- **租约与权威分离**：心跳只更新 `LeaseState.last_heartbeat` 和过期时间；只有切换或接管才修改 `OwnershipBinding.epoch`。因此百万级心跳不会变成百万级迁移变更。
- **分片内分片锁**：租约表按 `partition_id hash` 分 64/128 个锁桶，心跳更新不阻塞其他分区；避免全局锁和大 map 扩容。
- **本地优先**：心跳发往当前权威协调集群；切换后通过 Route Push 和响应中的 `migrate_hint` 平滑改发 C1，客户端保留 C0/C1 两个预热连接。
- **TTL 与间隔**：默认心跳间隔 2 s、租约 TTL 10 s，允许连续 3 次丢失；切换栅栏额外给予至少一个心跳周期的宽限，避免 9 秒切换窗口内租约被误判过期。
- **QoS 与背压**：心跳请求进入独立队列；迁移批处理、快照读取和对账任务使用低优先级资源组。心跳队列等待时间超过 20 ms 时，迁移调度器立即降速。

### 7.3 测量与门禁

- 服务端记录 `heartbeat_queue_wait_ms`、`heartbeat_handle_ms` 和客户端观测 `heartbeat_rtt_ms` 三组直方图；验收以客户端端到端 p99 为准。
- 迁移全程按 1 分钟窗口统计 p99；要求所有窗口 ≤ 120 ms，且迁移开始/结束前后各 10 分钟的 p99 差值不超过 20 ms 作为额外稳定性目标。
- 压测按生产峰值的 1.5 倍聚合心跳和故障注入（单分片 leader 切换、100 ms 网络抖动、2 s GC pause）验证；若 p99 越线，先降低迁移 lane，而不是放宽心跳超时。

## 8. 对账、故障处理与回滚

### 8.1 四层对账

1. **切片级对账**：每个快照切片校验 `slice_id + count + content_hash`，传输损坏或重复直接重试。
2. **范围级对账**：切换前比较 `RangeDigest`，不一致范围禁止切换并只重传差异。
3. **批次级读回**：T5 提交后立即从 C1 读取全部 256 个权威记录，核对 `epoch、authority_cluster、owner_writer_id、version`；同时从 C0 读取退役状态。
4. **全量不变量扫描**：迁移期间每 30 s 扫描一次 Journal 与目录，迁移结束后连续 24 h 每 5 min 扫描；检查每个分区恰好一个权威、epoch 单调、C0/C1 版本与 Journal 一致、写网关 fence 水位不回退。

对账结果形成不可变审计事件：`job_id、batch_id、partition_id、phase、old_epoch、new_epoch、digest_before、digest_after、evidence_ref、timestamp`。审计日志保留至少 90 天，供 S1/S2 事故追溯。

### 8.2 故障矩阵

| 故障 | 检测 | 处理 | 正确性保证 |
| --- | --- | --- | --- |
| MO active 崩溃 | Raft leader 心跳/租约超时 | standby 接管，恢复未完成票据；worker 凭幂等键重试 | 票据持久化，批次不会被两个 MO 同时提交 |
| Worker 崩溃 | 任务租约超时 | 其他 worker 领取同批次，重复阶段按 ticket/version 幂等 | CAS 拒绝旧版本，状态只前进或安全回滚 |
| C0 分片不可用 | 目录健康检查/心跳错误 | 暂停相关范围切换；已在后台复制的切片保留；必要时等待副本恢复 | 未提交批次权威仍在 C0 或明确中止 |
| C1 激活失败 | T6 健康与读回失败 | T5 前中止；T5 后切换 C1 副本或发起反向票据 | 不删除权威记录，不出现空属主 |
| 旧 Writer 延迟/陈旧 | fence 水位与 `StaleFence` 指标 | 写网关拒绝旧 epoch；客户端刷新路由并幂等重试 | 旧写入不能在新 epoch 后成功 |
| 网络分区 | deadline、Raft/心跳超时 | 受影响批次暂停；MO 多数派可用时继续其他分区 | 分区级隔离，不影响其他批次 |
| 时钟偏移 | NTP 与服务端时间校验 | 租约以服务端单调时钟为准；epoch 作为逻辑围栏 | 不依赖跨机器墙钟决定权威 |
| 校验和不一致 | RangeDigest/读回失败 | 冻结范围、重传切片；连续失败转人工修复 | 坏目录不会进入切换 |
| 心跳延迟越线 | p99 窗口告警 | 自动降迁移 lane/批大小；必要时暂停作业 | 心跳 QoS 优先，避免迁移拖垮控制面 |

### 8.3 回滚策略

- **提交前回滚（首选）**：T1–T4 任一门禁失败或预算即将耗尽时，MO 将票据置为 `ABORTED`，C0 批次从 `FENCING_OLD` CAS 回 `ACTIVE_OLD`，释放旧租约栅栏；C1 staging 数据保留但不可见。业务只看到有限的快速重试，不发生权威翻转。
- **提交后单批回滚**：T5 已提交但 T6/T7 或即时读回失败，创建反向票据 `REVERSE_<batch_id>`，以 `current_epoch + 1` 把权威从 C1 切回 C0；反向增量日志持续记录 C1 绑定变化，回滚协议仍满足 9 秒预算和单写者不变量。
- **全局回滚**：当错误批次率超过 1%、心跳 p99 连续 3 个窗口 >120 ms 或不变量扫描发现任何 S1/S2/S7 异常时，暂停新批次并按已提交批次的逆序执行反向切换；路由配置和 SDK 版本同步回退。
- **延迟退役保护**：切换后 C0 保持只读并运行反向变更流至少 24 h；旧路由缓存 TTL 最长 60 s，且收到 fence/route change 立即刷新。7 天观察无异常后才删除 C0 目录副本并回收集群。

回滚演练必须在预发环境至少完成两轮，覆盖“T5 后 MO 崩溃”“C1 leader 在 T6 重启”“旧 writer 持续发旧 epoch 写”“迁移中断 10 分钟后续跑”四类场景。

### 8.4 关键接口摘要

```protobuf
service MigrationOrchestrator {
  rpc StartPlan(StartPlanRequest) returns (PlanStatus);
  rpc GetPlan(GetPlanRequest) returns (PlanStatus);
  rpc ClaimBatch(ClaimBatchRequest) returns (BatchTicket);
  rpc ReportPhase(PhaseReport) returns (Ack);
  rpc RollbackBatch(RollbackRequest) returns (BatchTicket);
}

service OwnershipDirectory {
  rpc ResolveOwnership(ResolveRequest) returns (OwnershipBinding);
  rpc Heartbeat(HeartbeatRequest) returns (HeartbeatResponse);
  rpc CommitBinding(CommitBindingRequest) returns (CommitResult); // CAS + epoch fence
  rpc ApplyDelta(ApplyDeltaRequest) returns (ApplyDeltaResponse);
  rpc RangeDigest(RangeDigestRequest) returns (RangeDigestResponse);
}

message HeartbeatRequest {
  string node_id = 1;
  uint64 heartbeat_seq = 2;
  repeated LeaseRef leases = 3; // partition_id, epoch, lease_id
}

message CommitBindingRequest {
  string batch_id = 1;
  string partition_id = 2;
  uint64 expected_version = 3;
  uint64 expected_epoch = 4;
  uint64 new_epoch = 5;
  string target_cluster = 6;
  string active_writer_id = 7;
  uint64 route_version = 8;
}
```

所有写接口要求幂等键；`CommitBinding` 必须在目录强一致存储上执行 compare-and-swap，不能由客户端“先读再写”实现。

## 9. 可观测性与验证方案

### 9.1 指标与告警

| 指标 | 类型 | 验收/告警 |
| --- | --- | --- |
| `ownership_dual_writer_total` | counter | 任何非零即 critical，自动冻结迁移 |
| `ownership_orphan_window_total` | counter | 任何非零即 critical |
| `ownership_reconcile_mismatch_total` | counter | >0 阻断对应范围 |
| `ownership_cutover_duration_seconds` | histogram | 全部 ≤ 9；p99 ≤ 4.5；p999 ≤ 7.8 |
| `ownership_migration_partitions_total{phase,result}` | counter | 每阶段进度与失败数 |
| `ownership_migration_job_elapsed_seconds` | gauge | ≤ 720 |
| `ownership_heartbeat_rtt_seconds` | histogram | p99 ≤ 0.12；>0.10 警告，>0.12 降速 |
| `ownership_heartbeat_queue_wait_seconds` | histogram | p99 ≤ 20 ms |
| `ownership_migration_bytes_total{direction,type}` | counter | 计算 `B_mig/B_baseline ≤ 0.55` |
| `ownership_range_digest_lag` | gauge | 切换批次 lag ≤ 1 s |
| `ownership_fence_reject_total` | counter | 预期陈旧请求可观测；非预期高增长触发排查 |
| `ownership_route_stale_refresh_total` | counter | 验证路由收敛，不把正常缓存刷新误判为故障 |

所有日志包含 `job_id、batch_id、partition_id、epoch、phase`，并与 trace ID 关联。仪表盘按全局、协调集群、分片、批次和分区热度五个下钻层级展示；S1/S2 事件必须能在 1 分钟内定位到具体批次、旧新 epoch 和证据链。

### 9.2 测试金字塔

**单元与属性测试**

- 状态机非法跳转、CAS 版本冲突、epoch 回退拒绝、票据重复提交。
- 批次规划在 N=1,000,000、batch=256、lanes=64 下的轮数、速率和最坏完成时间。
- 带宽编码器/增量编解码、压缩后大小模型、RangeDigest 一致性。
- 聚合心跳的租约更新、过期判定、分片锁和 deadline 传播。
- 基于随机操作序列的线性一致性/单写者属性测试：模拟提交、重试、崩溃、延迟和陈旧 token。

**集成与故障注入**

- 用容器启动 C0/C1 Directory、MO Raft、fake Writer/Gateway；先以 10,000 分区验证端到端。
- 注入 MO leader 被杀、Worker 崩溃、C0/C1 分片 leader 切换、网络延迟/丢包/分区、磁盘延迟、GC pause、时钟偏移。
- 故意让旧 Writer 在 CAS 提交后继续写，断言所有旧 epoch 写被 fence；重复投递切换票据，断言状态只推进一次。
- 校验迁移暂停 10 分钟后恢复、断点续传、切片损坏重传和回滚后再次迁移。

**规模与性能演练**

- 构造 1,000,000 条真实大小的所有权记录和 4,096 个聚合心跳节点；按生产峰值 1.5 倍发送心跳。
- 使用确定性时钟或独立压测环境运行至少 3 轮完整迁移，记录每批耗时分布、总完成时间、心跳 p99/p999、迁移字节数、CPU/内存/网络。
- 回放同一变更 trace 到朴素基线和优化链路，计算带宽比；每轮结果归档，包含配置、记录大小、压缩率和重试字节。
- 执行 24 小时稳定性运行：迁移完成后持续心跳、常规所有权变更和周期性对账，确认无内存泄漏、文件句柄增长和对账差异。

### 9.3 验收清单

- [ ] S1：迁移全程及结束后 30 分钟，双写主注入探针和审计计数均为 0。
- [ ] S2：不变量扫描无空属主；所有批次状态可追溯到唯一权威记录。
- [ ] S3：1M 规模演练中每个分区切换耗时 ≤ 9 s，且混沌场景无超时未恢复。
- [ ] S4：连续 3 轮百万分区迁移完成时间 ≤ 720 s，最坏规划路径 648 s。
- [ ] S5：迁移和故障注入期间心跳端到端 p99 ≤ 120 ms。
- [ ] S6：相同 trace 下迁移带宽比连续 3 次 ≤ 0.55。
- [ ] S7：新旧目录、Journal、路由和 fence 水位全量对账差异为 0。
- [ ] 回滚演练通过提交前中止、提交后反向切换、全局回滚和断点续跑。
- [ ] 监控告警、Runbook、值班升级和灰度回滚负责人已确认。

## 10. 上线节奏与 Runbook

### 10.1 分阶段落地

| 阶段 | 周期 | 内容 | 出门标准 |
| --- | --- | --- | --- |
| M1 协议内核 | 第 1–2 周 | 所有权模型、CAS/epoch、状态机、票据和单元/属性测试 | 状态机与单写者测试全绿 |
| M2 复制与带宽 | 第 3–4 周 | 快照、Delta、RangeDigest、压缩编码、限速和对账 | 回放带宽比 ≤ 0.55，校验零差异 |
| M3 服务与可观测 | 第 5–6 周 | Directory API、聚合心跳、Route Push、MO HA、指标告警 | 10k 分区集成和混沌通过 |
| M4 规模演练 | 第 7 周 | 1M 分区压测、1.5 倍心跳、3 轮 SLO 验收和回滚演练 | S1–S7 全部满足 |
| M5 生产灰度 | 第 8 周 | 影子复制、1%/10%/50% 批次灰度、最终百万切换 | 每档观察至少 30 分钟无零容忍事件 |

### 10.2 最终切换时间线

- `T-60 min`：冻结目录 schema 和非必要配置变更；确认 C1 容量、证书、网络、QoS、告警和值班；启动基线带宽 trace。
- `T-30 min`：启动全量快照和增量复制；MO 进入 `ARMED`；回滚反向流和 Runbook 就位。
- `T-5 min`：所有范围完成首轮对账；心跳 p99、CPU、网络和带宽预测门禁通过；通知业务方切换窗口开始。
- `T0`：启动 64 lane、256 分区/批的滚动切换；看板按批次展示 9 秒预算剩余。
- `T+12 min`：目标所有分区 `RECONCILED`；若调度器因故障暂停，按 Runbook 决定续跑或回滚，不以跳过对账换取时间。
- `T+30 min`：完成全量读回和不变量扫描；保持反向同步；输出 SLO 报告。
- `T+24 h`：无 S1/S2/S7 和心跳违规后，C0 转只读；`T+7d` 后下线旧协调集群并回收资源。

### 10.3 灰度策略

先迁移 `1,000` 个低风险分区验证真实网络和客户端版本，再按 `1% → 10% → 50% → 100%` 推进。每一档都验证路由收敛、心跳改连、fence 拒绝、对账和回滚。最终 1M 作业内部仍使用 256 分区小批滚动，因此灰度档位与作业内批次是两层爆炸半径控制。

## 11. 主要风险与对策

| 风险 | 可能后果 | 对策 |
| --- | --- | --- |
| 新旧目录编码或版本语义不一致 | 对账误报、错误切换 | 阶段 M2 统一 schema 和编解码；用生产 trace 双算；影子复制期只比对不切换 |
| 客户端缓存旧路由且未及时刷新 | 少量写打到旧协调集群 | 旧 epoch fence、写网关水位拒绝、`RouteChanged` 主动推送、短 TTL 和错误即时刷新 |
| 切换窗口内慢请求排空超时 | 9 秒预算被长尾打破 | T3 固定预算 + fence 截断 + 幂等重试；热点拆单批；慢分区延后到低峰 |
| 百万分区调度倾斜 | 12 分钟无法完成 | 512 分片 hash 均匀化、工作窃取、128 复制 worker、64 切换 lane 和动态并发 |
| 迁移复制挤占心跳 | 心跳 p99 破 120 ms | 独立 QoS/线程池、聚合心跳、迁移限速与自动降 lane；心跳门禁控制调度 |
| 带宽优化过度导致可靠性下降 | 断点续传复杂或校验不足 | 压缩/增量只作用于复制表示；每切片和 RangeDigest 双校验；保留全量快照兜底 |
| MO 或 C1 故障 | 批次卡住或回滚复杂 | Journal Raft、票据幂等、副本接管、提交前后分别设计中止/反向回滚 |
| 网络分区发生在 T5 附近 | 新旧状态判断分歧 | 以持久化 CAS/CommitJournal 为线性化点；epoch 单调；分区级暂停而非全局猜测 |
| 迁移期间发生常规 rebalance | 所有权变更与迁移竞争 | 迁移窗口冻结常规重平衡；所有变更经 MO 票据和同一 CAS 通道 |
| 旧集群过早下线 | 无法快速回滚 | C0 只读 + 反向同步保留 24 h，7 天观察后才退役；下线前再次全量对账 |

## 12. 关键设计结论

- **单写者不是靠“尽量不双写”，而是靠唯一权威 CAS + 单调 epoch + 写路径 fence 三层强制**；即使路由缓存陈旧，旧写入也无法在新 epoch 后成功。
- **9 秒只用于有界临界区**：快照、增量和大部分校验提前完成；临界区预算上限 8.6 s，watchdog 在 9 s 硬截断，并区分提交前中止与提交后反向回滚。
- **12 分钟可由批次并发核算证明**：3,907 批、64 lane、每批最坏 9 s，切换最坏 558 s；加上初始化和对账共 648 s，保留 72 s 余量；规划吞吐 1,820 partitions/s，高于 required 1,389 partitions/s。
- **心跳 p99 用聚合、本地化租约和 QoS 隔离控制**：100 ms 内部预算覆盖网络、队列、租约更新和 GC 抖动，120 ms 作为硬验收线。
- **带宽降到基线 55% 靠语义拆分和紧凑增量，而非单纯限速**：稳定绑定与易变租约分离、二进制压缩、字段级 Delta、RangeDigest 跳过一致范围和切片幂等续传；示例模型为 49.2%，验收红线为实测 ≤ 55%。
- **所有指标都有可执行验收方式**：仓库内确定性规模仿真、生产 trace 带宽回放、故障注入、不变量扫描和两轮回滚演练共同构成上线门禁。

仓库附带纯 Python 标准库实现的确定性仿真 `sim/ownership_migration.py`，用于把调度、fence、心跳和带宽预算变成可重复执行的断言；它不是生产实现，而是容量与协议不变量的参考模型。若后续提供现有协调集群的语言、存储（etcd/Consul/自研 KV）、心跳协议和目录记录大小，可将接口与预算进一步替换为真实延迟模型和实现级测试。

## 13. 量化仿真与复现

### 13.1 运行方式

```bash
python3 -m py_compile sim/ownership_migration.py tests/test_ownership_migration.py
python3 -m unittest discover -s tests -v
python3 -m sim.ownership_migration
python3 -m sim.ownership_migration --json
```

仿真使用固定随机种子，不依赖第三方包；`--partitions` 可缩小规模用于快速检查，默认参数就是 1,000,000 分区、256 分区/批、64 lane。

### 13.2 已验证结果

当前环境实际运行结果：

| 检查项 | 仿真结果 | 门槛 | 结论 |
| --- | ---: | ---: | --- |
| 批次数 | 3,907 | `ceil(1,000,000/256)` | PASS |
| 最坏规划完成时间 | 648.0 s | ≤ 720 s | PASS |
| 随机延迟仿真完成时间 | 270.16 s | ≤ 720 s | PASS |
| 切换耗时 p99 / p999 / max | 4.083 / 4.780 / 5.666 s | p99 ≤ 4.5 s、p999 ≤ 7.8 s、max ≤ 9 s | PASS |
| 心跳 p99 / p999 | 91.83 ms / 102.90 ms | p99 ≤ 120 ms | PASS |
| 带宽比 | 0.492 | ≤ 0.55 | PASS |
| 状态机违规 | 0 | 0 | PASS |
| 旧 epoch 写被拒绝 | 1,000,000 / 1,000,000 | 全部拒绝 | PASS |
| 单元测试 | 8/8 通过 | 全绿 | PASS |

说明：仿真中的切换延迟采用确定性随机分布（多数批次 1.7–4.1 s，约 0.8% 批次增加长尾，上限钳制在 8.6 s）；调度容量证明仍使用每批 9 s 的最坏值，因此 648 s 的保守完成时间不依赖随机分布。心跳模型包含聚合、网络、API、租约更新、迁移队列和罕见 GC 尖峰，参数应在接入生产压测后替换为实测分布。

### 13.3 仿真覆盖的协议性质

- `OwnershipRegistry` 用紧凑 `bytearray` 和 `array('I')` 保存百万分区状态与 epoch，避免仿真本身成为内存瓶颈。
- 每批经历 `OLD → FENCING_OLD → NEW`；提交时 epoch 从 0 增到 1，并更新 fence watermark。
- 对每个分区用旧 epoch 发起写，断言全部被拒绝；用新 epoch 写则被接受。
- `simulate_abort_and_retry()` 覆盖栅栏后提交前中止、回到旧权威、再次栅栏并成功的路径。
- 带宽账本直接校验优化/基线比例；调度函数同时给出最坏轮次和随机仿真 makespan。

该仿真可作为后续实现的可执行规格：生产代码应把其中的状态转换、CAS 条件、deadline 传播和指标口径映射到真实 Directory/Lease/Write Gate。

不满足门禁的批次留在 `SYNCING/READY_TO_SWITCH`，调度器处理其他批次；这不会产生无主分区，因为权威仍在 C0。
