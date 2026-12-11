# 容器卷挂载目录：两套编排存储逐步迁移设计

## 1. 问题与硬约束

容器卷的挂载目录及其编排映射需要从旧编排存储 A 逐步迁移到新编排存储 B。
迁移期间业务不能读到错误目录，也不能在切换前后向两套存储重复写同一卷。
一次节点/容器重载只能取得一个完整、不可变、属于同一存储面的卷映射代际。

| 约束 | 验收门槛 | 本仓库参考验证 |
| --- | --- | --- |
| 错误挂载 | 0 | 快照构造拒绝混面；真实 10k 目录切换后审计 0 不一致 |
| 双重写 | 0 | 目标在发布前仅为暂存；切换后旧面写请求被栅栏拒绝 |
| 单次切换 | ≤ 9 s | 100 个域模型最大 1.318 s；1.8 倍保守规划最大 2.373 s |
| 万卷迁移 | ≤ 480 s | 24 worker 仿真 250.697 s；按单任务最大时长的硬界 375.3 s |
| 挂载查询 p99 | ≤ 80 ms | 100k 次内存点查 p99 ≈ 0.002 ms；HTTP 回环结果见报告 |
| 临时元数据 | ≤ 128 MiB | 实测 journal + 快照 3.804 MiB |

这些数字来自 `python3 -m sim.run_migration` 生成的
`artifacts/volume-migration-report.json`。仿真中的拷贝耗时是显式保守模型；
真实文件系统规模实验使用 10k 个轻量目录，主要验证控制面、原子发布、校验和
查询路径，不能替代生产数据量下的带宽压测。

## 2. 核心设计结论

1. **数据迁移与映射切换分离**：后台按卷/域复制、校验、对账；切换临界区不搬
   全量数据，只做写栅栏、尾部追平、原子发布和重载确认。
2. **按 ReloadDomain 原子切换**：把一次节点 agent 重载会读取的卷集合定义为
   一个域（通常是节点或一组有共同重载窗口的容器）。域内所有卷属于同一个
   `MappingSnapshot`，快照只能标记为 A 或 B，构造期就禁止混面。
3. **不可变快照 + 单调代际 + CAS**：目录服务保存每个域的当前快照指针；发布
   使用 expected generation CAS。查询先取当前不可变快照，再在快照内点查，
   并发发布不会让一次查询读到半旧半新的映射。
4. **目标目录先暂存、后校验、再原子改名**：复制到 B 存储根下的私有暂存目录，
   全量目录摘要一致后 `rename` 到最终路径；未发布的新目录不会出现在任何挂载
   映射中。
5. **写栅栏先于路由翻转**：切换时先让 A 侧进入只读/写租约失效状态并排空在途
   写，再追平最后增量；发布 B 快照后才允许 B 面写入。系统没有“A/B 双写”路径。
6. **陈旧重载 fail-closed**：节点携带旧 generation 请求应用时，若目录当前代际
   已更新则拒绝挂载并上报；节点继续使用上一已确认快照，直到取得新快照。

## 3. 总体架构

```text
┌──────────────────────── 迁移控制面 ────────────────────────┐
│ Inventory/Planner  10k VolumeSpec → ReloadDomain/Wave       │
│ MigrationScheduler  bounded workers, retry, deadline        │
│ Reconciler         Merkle/目录摘要、行数、字节数、抽样读     │
│ CutoverCoordinator fence → tail → CAS publish → reload ack  │
└──────────────┬───────────────────────────────┬──────────────┘
               │ 状态/WAL/CAS                   │ 复制与校验
               ▼                               ▼
┌──────────────────────┐             ┌──────────────────────┐
│ Metadata/Catalog KV  │             │ Orchestration A      │
│ active snapshot/domain│◄───────────►│ old mount directories│
│ generation/fence epoch│   watch     │ write fence/readonly │
└──────────┬───────────┘             └──────────────────────┘
           │ immutable snapshot watch / HTTP query
           ▼
┌──────────────────────────────────────────────────────────┐
│ Node Reloader / Container Runtime Adapter                 │
│ verify fingerprint/generation → apply mount transaction    │
│ → receipt(domain, generation, plane, mapping count)         │
└──────────────┬─────────────────────────────────────────────┘
               ▼
        Running containers receive one coherent mapping set

               Copy workers: A directories → B/.staging →
               checksum verify → atomic rename → B directories
```

生产中的 Metadata/Catalog 应使用 etcd、Consul 或强一致事务 KV；节点侧保留
watch 缓存和最近一次已确认快照。参考实现用进程内 `MountCatalog` 表达相同的
快照与 CAS 语义，并提供可选 stdlib HTTP 端点测量查询路径。

## 4. 关键数据模型

### 4.1 VolumeSpec 与 ReloadDomain

`VolumeSpec` 是不可变迁移清单条目，包含全局唯一 `volume_id`、
`domain_id`、`container_id`、存储内相对路径、wave 和规模估计。

- 卷 ID 一旦分配不复用；失败重试和对账均以它为幂等键。
- 同一容器的多个卷必须落入同一 `domain_id` 和同一切换批次，避免容器一次重载
  看到部分卷在 A、部分卷在 B。
- `domain_id` 建议对应节点或可原子重载的主机/机架分组；参考规模使用 100 个
  域，每域 100 卷。

### 4.2 MountMapping 与 MappingSnapshot

`MountMapping` 记录一个卷的唯一挂载来源：存储面 `plane`、存储根、相对目录、
容器内挂载点、`generation`、`fence_epoch`、目录摘要、文件数和字节数。

`MappingSnapshot` 是某个域在某一代际的完整映射集合。其构造函数强制执行：

- 卷 ID 唯一；
- 每个 mapping 的 `domain_id` 等于快照域；
- 所有 mapping 的 `plane` 相同；
- 所有 mapping 的 `generation` 等于快照 generation。

因此“一次重载只能获得一套卷映射”不是靠调用方约定，而是类型和构造校验保证。
快照本身不可变（frozen dataclass + tuple），发布后不能被原地修改。

## 5. 逐步迁移状态机

每个域和卷使用带版本号的状态机；所有转移先写 WAL/元数据再执行副作用，
操作以 `operation_id` 或 `volume_id + generation` 幂等。

```text
PLANNED
  │ 调度复制
  ▼
COPYING ──复制/校验失败──► FAILED ──重试──► COPYING
  │ 暂存目录摘要与源一致
  ▼
VERIFIED
  │ 增量同步持续追平、全量对账通过
  ▼
READY_FOR_CUTOVER
  │ 9s 预算预检通过
  ▼
WRITE_FENCED（A 只读/写租约失效，在途写排空）
  │ 最后增量 + 二次校验
  ▼
CUTTING（构造 B 单平面快照，CAS 发布 generation+1）
  │ 节点重载回执满足条件
  ▼
SWITCHED（WriteGate=NEW_ONLY，B 成为唯一可写权威）
  │ 切换后对账 + 保留窗口
  ▼
OLD_RETIRED（A 目录删除/归档，元数据标记完成）

任意临界区步骤失败且尚未提交新快照：
  WRITE_FENCED/CUTTING ──► 释放 A 栅栏 ──► READY_FOR_CUTOVER
```

关键边界是 **CAS 发布新快照**：发布前查询和重载始终只能得到 A 快照；发布是
元数据存储上的单次原子事务。发布后的失败补偿必须区分“节点尚未应用”和
“已有节点按 B 提供服务”：前者可回滚目录指针并恢复 A 写；后者应走正向修复或
反向增量同步，不能静默把已写入 B 的数据切回 A。

## 6. 迁移与切换流程

### 阶段 0：盘点与容量基线

- 从 A 编排存储导出全部卷目录、挂载关系、容器/节点归属和权限信息。
- 生成 `VolumeSpec`，按容器亲和性和节点重载域分组；10k 卷切成 100 个域、
  每域 100 卷，也可按生产节点数调整。
- 对每个源目录计算有序文件清单和 Merkle 风格摘要（相对路径、逐文件 SHA-256、
  大小），作为复制前后的一致性凭证。
- 在目标存储和工作机上实测单卷拷贝耗时、带宽、元数据 IOPS；用真实直方图替换
  `sim/workload.py` 中的保守时长模型。

### 阶段 1：后台批量复制（不计入 9 秒切换）

- 调度器以有界 worker 并行复制 wave；每个卷使用唯一 `.staging/<volume>`
  私有目录，支持失败重试且不影响最终路径。
- 复制采用 `rsync -aH --partial --checksum` 或等价分块复制；落地后重新计算
  目录摘要并与源清单逐项比较。
- 校验通过后在 B 存储同一文件系统内原子 `rename` 到最终目录；跨文件系统时
  暂存目录必须位于目标存储根内，保证 rename 原子。
- 此阶段 active catalog 仍发布 A 快照，B 目录没有任何挂载引用；因此即使复制
  失败或目标目录损坏，运行容器也不会挂载它。

### 阶段 2：增量追平与对账

- 对仍在变化的卷周期执行增量同步，记录源快照水位和文件摘要版本。
- 切换前要求复制延迟、待同步字节和校验失败数低于阈值；对每个域做一次全量
  目录摘要对账和抽样读取。
- 元数据台账只保存精简映射、事件和摘要；参考实现将 10k 映射、100 个域快照和
  200 条域事件持久化后仅占 3.804 MiB。生产中保留 7–30 天 WAL 与多代快照也应
  通过分片/压缩控制在 128 MiB 的临时迁移元数据预算内；超出时优先归档旧事件，
  不允许无界内存累积。

### 阶段 3：9 秒临界切换

每个域独立执行，步骤和预算见第 7 节。协调器在开始前用
`CutoverPolicy.worst_case_ms(mapping_count)` 做容量闸门；保守最坏值超过
9000 ms 直接拒绝该域切换，继续后台追数据并缩小域或批次。

1. **写栅栏**：将 A 侧对应卷置为只读或撤销写租约/fence token；等待已提交
   写完成。写网关在栅栏期间返回明确的 `WriteBlocked`，生产可在入口短时排队
   （队列上限按 2 秒写入量设置），但不向 B 双写。
2. **尾部追平**：在 A 已静止后执行最后一次增量复制和摘要校验；正常情况下
   后台同步已使尾部接近零。待复制字节超闸门则中止本域切换并解除栅栏。
3. **构造候选快照**：生成 `plane=NEW`、`generation=current+1`、新
   `fence_epoch` 的不可变快照和指纹；再次验证目标目录存在且摘要匹配。
4. **原子发布**：在强一致 KV 中以 `expected_generation=current` 做 CAS 写入。
   这是唯一的映射翻转点；`MountCatalog.publish` 用同样的 CAS 和单调代际规则。
5. **节点重载**：node agent/watch 收到新快照后校验指纹、代际和源路径，调用
   运行时挂载事务（更新 bind/网络卷映射或按编排约定重载容器），返回
   `ReloadReceipt`。旧 generation 的重载请求被 `NodeReloadApplier` 拒绝。
6. **提交新写面与栅栏确认**：所有必要回执到达后，`WriteGate=NEW_ONLY`；
   A 侧保持只读并进入观察/回滚保留期。

### 阶段 4：切换后对账与旧存储退役

- 对全部 10k 卷执行独立查询路径审计：`catalog.query(volume_id)` 得到的 B
  路径必须存在，重算摘要必须等于映射摘要。参考真实规模实验结果为
  `post_audit_mismatches=0`。
- 监控挂载错误、`StaleGeneration`、栅栏拒绝、查询 p99、复制延迟和切换耗时。
- A 根目录保持只读保留一个回滚窗口；若需要回滚且 B 尚无确认写入，可恢复 A
  快照并解除 A 只读；若 B 已写入，则先把增量反向同步回 A，再切换。
- 对账和保留期结束后删除 A 目录与旧快照，迁移完成。

## 7. 9 秒切换预算

参考策略对每域 100 个映射的模型预算为：

| 阶段 | 建模耗时 | 生产控制要点 |
| --- | ---: | --- |
| 写栅栏/只读生效 | 300 ms | 存储 fence/remount-ro + 在途写排空，并行按卷执行 |
| 尾部追平与校验 | 175 ms | 后台已追平；仅处理有界 tail bytes，超限放弃 |
| CAS 发布快照 | 48 ms | etcd/事务 KV 单次提交，节点 watch 本地缓存 |
| 节点重载/挂载事务 | 535 ms | 本地挂载操作并行；预拉取/预热，避免冷元数据 |
| 栅栏确认/传播 | 260 ms | generation watch + 回执屏障 |
| 合计计划值 | 1318 ms | 各阶段独立 histogram 和截止时间 |
| 1.8 倍保守规划上界 | 2373 ms | 仍仅为 9000 ms 的 26.4% |

生产上线时应把表中系数替换为 P99 实测，并保留至少 30% 抖动余量；任何阶段
超过子预算或总预算，协调器在提交前回滚该域。9 秒是**单次 ReloadDomain
切换**预算；100 个域可按节点故障域并行或按灰度批次推进，不要求所有域串行
在一个 9 秒窗口内完成。

## 8. 零错误挂载与零双重写的论证

### 8.1 零错误挂载

错误挂载可能来自四种路径，均有对应闸门：

1. **读到混合映射**：`MappingSnapshot.__post_init__` 拒绝不同 plane、不同
   domain、重复 volume 和 generation 不一致；测试
   `test_snapshot_requires_one_plane` 等覆盖。
2. **并发发布读到中间态**：查询先取得 `_active[domain]` 指向的不可变快照，
   再在快照内查找；发布只是替换字典引用并通过 CAS/单调代际检查。没有跨快照
   拼接 mapping 的读路径。
3. **陈旧节点应用旧映射**：重载必须携带当前 generation；
   `NodeReloadApplier.apply` 对不上当前代际即抛 `StaleGeneration`，且不生成
   receipt。真实规模实验中旧快照探针被拒绝。
4. **目标目录未复制完成或内容损坏**：复制到私有暂存目录，源/暂存/发布后摘要
   三重比对；只有校验通过才原子 rename，且新快照中的 digest 来自源目录。
   切换后独立审计重算所有 10k 目录摘要，`post_audit_mismatches=0`。

### 8.2 零双重写

系统不存在“同时把两个存储面作为 active mount”的状态：

- 复制期 B 目录位于 `.staging` 或最终新路径，但 catalog 只发布 A 快照；
  runtime 查询不到 B mapping，因此不会挂载 B。
- 每个域在任意时刻只有一个 active snapshot 和一个 `WriteGate` 状态：
  `OPEN_OLD → FENCED → NEW_ONLY`；失败可在发布前回到 `OPEN_OLD`。
- 栅栏先于 CAS 发布：A 侧在生产中通过 `mount -o remount,ro`、存储只读租约或
  fence token 强制拒绝写；参考 `WriteGate` 对 `FENCED` 和旧面写计数并抛
  `WriteGuardViolation`。
- 发布后 `NEW_ONLY` 只接受 NEW 写，OLD 写被拒绝；真实规模验证 100 个域的
  新面写均被接受、旧面写均被拒绝。
- 复制通道本身是幂等的：暂存目录唯一、文件校验和一致才发布；重试不会产生
  第二份权威映射，也不会把未校验副本暴露给容器。

需要强调：参考 `WriteGate` 是策略模型，不是内核强制。生产验收必须包含在真实
节点上对旧挂载点执行写探测，确认栅栏后写入返回 `EROFS`/fence error，而不是
仅检查控制面状态。

## 9. 吞吐、查询与元数据预算

### 9.1 万卷 8 分钟

最低平均吞吐为：

```text
10,000 volumes / 480 s = 20.83 volumes/s
```

参考容量模型使用 24 个复制 worker，每个卷的“复制 + 校验 + 重试开销”保守取
300–900 ms。即使所有任务都取最大值 900 ms，调度硬界为：

```text
ceil(10,000 / 24) × 900 ms = 417 × 900 ms = 375,300 ms = 375.3 s
```

该硬界低于 480 s，剩余 104.7 s（21.8%）给调度抖动、元数据竞争和重试。
确定性完成堆调度的实测 makespan 为 250.697 s，worker 利用率 99.8%。真实文件
系统实验在本机用 24 线程复制 10k 个含多个小文件的目录，拷贝并校验 wall time
为 23.139 s；该结果只证明小目录控制面开销，不代表大数据量吞吐。

生产容量评审应按卷大小分布、单盘/网络带宽和校验成本重新计算：

```text
T_copy ≈ Σ(bytes_i / B_effective) + N × t_metadata
T_deadline ≥ ceil(N / W) × t_p99_task
```

若 `T_deadline` 接近 480 s，应增加 worker、分片或并发存储通道；调度器会按
域/波次限流，避免迁移压垮在线 IO。

### 9.2 查询 p99 ≤ 80 ms

查询热路径是“volume_id → 注册 domain → 当前不可变快照 → mapping”的 O(1)
点查，不访问两个存储做合并。参考实现 100k 次随机查询的 p99 为约
0.002 ms（Python 进程内）；HTTP keep-alive 回环 2k 次结果写入报告。

生产预算建议：

| 查询路径段 | p99 预算 |
| --- | ---: |
| 节点本地 watch 缓存/快照查找 | ≤ 5 ms |
| JSON/proto 序列化与校验 | ≤ 5 ms |
| 本地 agent → Metadata 服务网络 | ≤ 45 ms |
| KV/索引点查 | ≤ 15 ms |
| 服务端排队与 GC 抖动 | ≤ 10 ms |
| 合计 | ≤ 80 ms |

节点应缓存已签名快照并支持 watch；查询服务多副本无状态，热点卷可走本地缓存。
上线后用 `QueryTrace.latency_ms` 按节点、域和存储面统计真实 p99/p999，而不是
只引用本仓库的基准数字。

### 9.3 临时元数据 ≤ 128 MiB

10k 条 mapping 的紧凑 JSON 约每条约 300–500 B，100 个域快照和事件 journal
在参考运行中实际落盘 `3,988,308 B = 3.804 MiB`。预算控制包括：

- `MetadataStore` 对实际持久化字节数做 128 MiB 上限检查，超限抛
  `BudgetExceeded` 并停止该批迁移；
- WAL/事件按域分片，旧事件归档或压缩，不把全部历史放进程内存；
- 快照使用紧凑编码/必要时二进制 codec，节点只缓存当前代际和必要的上一代；
- 暂存目录中的校验清单属于数据面临时文件，应与元数据台账分别计量并设置
  独立磁盘配额，避免 `.staging` 堆积。

## 10. 故障、回滚与运维

| 故障点 | 检测 | 处理 | 正确性影响 |
| --- | --- | --- | --- |
| 复制校验和不一致 | 源/暂存/发布后摘要比对 | 删除暂存，幂等重试；连续失败置 `FAILED` 并告警 | 新目录不发布，A 继续服务 |
| 尾部增量超预算 | tail bytes/耗时闸门 | 本域不切换，解除栅栏，下一轮继续同步 | 仅延迟该域灰度 |
| CAS 代际冲突 | expected generation 不匹配 | 重新读取当前快照并重建候选，最多有限重试 | 不会覆盖更新代际 |
| 节点重载失败 | applier 异常/回执缺失 | 提交前失败直接回滚；提交后按是否已有 B 写入选择补偿或反向同步 | 旧代际/旧面不会被静默挂载 |
| Metadata KV 不可用 | publish/watch 超时 | 协调器暂停新切换；节点继续使用最后已确认快照 | 不产生混面映射 |
| 旧存储栅栏失效 | 写探测仍成功 | 立即停止发布并触发存储侧只读/网络隔离 | 防止双写进入切换窗口 |
| 查询 p99 越界 | 直方图/超时指标 | 切回节点本地缓存或扩容查询分片，暂停灰度 | 查询仍只返回单快照 |

观测指标至少包括：每域切换阶段耗时与 9 s 预算余量、CAS 冲突数、回滚域数量、
复制字节滞后、校验失败数、栅栏拒绝写数、`StaleGeneration` 数、查询 p50/p95/
p99/p999、元数据字节数和 `.staging` 磁盘占用。所有事件带 `domain_id`、
`generation`、`fence_epoch` 和 `operation_id`，可按域回放。

推荐灰度顺序：先选 1 个无状态/低风险域做真实写探测和回滚演练，再按 10/100
个域分批；每批观察查询延迟、挂载成功率、写错误和对账差异。10k 卷的后台复制
可在 8 分钟容量窗口内并行完成；域切换彼此独立，单次 SLO 按域度量。

## 11. 参考实现与复现实验

代码仅使用 Python 标准库，Python 3.10+ 可运行（当前环境为 Python 3.14）。

```bash
make test       # 13 个 unittest：模型/CAS/文件系统切换/故障补偿/HTTP/万卷 SLO
make sim        # 确定性万卷仿真，约 0.3 s，不创建 10k 真实目录
make verify     # 确定性仿真 + 真实 10k 目录拷贝、切换、审计和 HTTP 基准
```

关键模块：

- `volume_migration/model.py`：`VolumeSpec`、`MountMapping`、单平面不可变
  `MappingSnapshot` 和统一限制。
- `volume_migration/catalog.py`：CAS 发布、回滚、代际查询和百分位基准。
- `volume_migration/storage.py`：目录摘要、私有暂存复制、校验和原子发布。
- `volume_migration/coordinator.py`：9 s 策略预算、栅栏、尾同步、发布、重载。
- `volume_migration/fence.py`：`WriteGate` 状态机、陈旧代际拒绝和重载回执。
- `volume_migration/scheduler.py`：完成堆调度与最坏时间界。
- `volume_migration/metadata.py`：128 MiB 临时元数据台账。
- `volume_migration/query_server.py`、`volume_migration/http_benchmark.py`：
  HTTP 查询端点和回环延迟基准。
- `sim/scale.py`：10k 卷/100 域确定性 SLO 仿真。
- `sim/real_scale.py`：真实临时文件系统 10k 卷端到端校验。

## 12. 本次环境实测结果

以下结果由最终 `make verify`（实际执行 `python3 -m sim.run_migration`）生成，
机器可读明细在 `artifacts/volume-migration-report.json`：

- 单元/集成测试：13 项全部通过。
- 万卷复制调度：仿真 makespan `250.697 s`；最大任务时长硬界 `375.3 s`；
  截止 `480 s`；worker 利用率 `0.998`。
- 域切换：100 个域全部通过；最大建模耗时 `1.318 s`；最大 1.8 倍保守规划
  `2.373 s`，均低于 `9 s`。
- 进程内挂载查询：100,000 次随机查询 p99 `0.002055 ms`，最大值
  `0.216721 ms`。
- HTTP keep-alive 回环查询：2,000 次 p99 `0.58409 ms`、p95
  `0.477644 ms`、最大值 `0.796371 ms`，低于 `80 ms`。
- 临时元数据：`3,988,308 B = 3.804 MiB`，低于 `128 MiB`。
- 真实文件系统 10k 轻量目录：建树 `0.444 s`，旧摘要 `0.793 s`，并发复制+校验
  `23.387 s`，切换总耗时 `0.078 s`，单域最大切换墙钟 `0.865 ms`，切换后独立
  审计不一致数 `0`。
- 正确性探针：100 个域切换后新面写全部接受、旧面写全部拒绝；旧 generation
  重载被 `StaleGeneration` 拒绝；所有活动快照均为 NEW 单平面。

这些实测证明参考实现的控制面不变量和预算模型自洽；进入真实生产时，仍需用
真实卷大小、网络/磁盘带宽、容器运行时重载耗时和 Metadata KV 延迟替换仿真
系数，并在预生产环境执行旧挂载点写栅栏探测与故障注入。
