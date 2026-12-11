# 工作流运行目录代际迁移设计：按实例固定代际与步骤边界切换

## 1. 背景、范围与目标

### 1.1 背景

工作流引擎的运行目录（run directory：运行状态、已完成步骤记录、worker
租约）当前托管在旧协调存储（OLD），需要在线迁移到新协调存储（NEW）。
迁移期间引擎持续接单、持续推进步骤，不能停机搬迁。

运行模型：每个运行实例按固定步骤序列 `0..N-1` 推进；一个步骤包含一次
外部副作用（发消息、扣款、回调等）和一次运行目录提交。消息与任务均为
at-least-once 投递，worker 可能在“副作用已执行、提交未完成”之间崩溃。

### 1.2 硬性目标（验收 SLO）

| 编号 | 目标 | 量化标准 |
| --- | --- | --- |
| S1 | 处理中实例只能沿一个已完成步骤继续 | 切换点必须落在完整步骤边界；新旧存储的步骤集合逐实例一致，跨库步骤跳过 = 0 |
| S2 | 重复副作用为零 | 迁移全周期内每个 `(run_id, step_index)` 的真实副作用执行次数 ≤ 1 |
| S3 | 切换不超过 12 秒 | 从 `begin_cutover` 到 `finish_cutover` 的墙钟时间 < 12 s |
| S4 | 回填时限 | 50,000 个运行实例在 6 分钟（360 s）内完成回填、追平、校验与切换 |
| S5 | 启动速率保护 | 迁移窗口内新运行启动速率 ≥ 基线的 55% |
| S6 | 禁止混代读取 | 业务侧拿到的任一运行状态只来自一个代际；混代读取 = 0，错代访问被栅栏拒绝并重试 |

### 1.3 非目标

- 不改变工作流步骤语义、副作用接口与失败重试策略。
- 不做跨实例的分布式事务；不要求两个存储之间具备原子提交协议。
- 不迁移已归档/已删除的历史运行目录。

## 2. 总体方案

### 2.1 方案结论

采用 **旧存储迁移期写权威 + 一致快照回填 + 有序 CDC 追平 + 每实例租约
排水后在步骤边界 repin + 旧存储代际栅栏 + 路由整实例固定**。

四条核心原则：

1. **代际以运行实例为单位固定（pin）**。一个实例在任意时刻只归属一个
   存储代际，所有读取都经过路由表，业务代码无法从两个库拼接状态。
2. **切换点只能是已完成步骤边界**。迁移器等待该实例的 worker 租约释放，
   校验新旧副本的版本与校验和完全一致后才移动 pin；步骤中途的实例
   不允许切换。
3. **副作用幂等键先占后执行**。worker 在所属存储上以
   `effect_id = run_id#stepN` 做条件预留，抢到才执行副作用；崩溃恢复时
   只补提交、不重复执行。
4. **旧代际安装栅栏（fence）**。repin 先在 OLD 安装 fence 再发布新路由，
   持有旧路由的访问收到 `StaleGenerationError`，由 worker 透明刷新路由
   并在 NEW 上重试，错代结果永远不会返回给业务。

### 2.2 组件与数据流

```
                       控制面 RouteRegistry（单调 epoch）
                                  │ 路由推送
        ┌─────────────────────────▼──────────────────────────┐
        │                    Router                            │
        │  pins: run_id -> {generation, version, checksum}    │
        └───────┬───────────────────────────────┬─────────────┘
                │ route(run_id)                  │ admit / repin
        ┌───────▼────────┐               ┌───────▼────────┐
        │ StepWorker 池   │  租约/幂等键  │   Migrator      │
        │ 路由→租约→读    │◀────────────▶│ 回填/CDC/校验/  │
        │ →副作用→CAS提交 │               │ 排水/栅栏/repin │
        └───────┬────────┘               └───────┬─────────┘
                │                                 │ 快照扫描/CDC
        ┌───────▼────────┐               ┌───────▼─────────┐
        │ OLD 协调存储    │──变更日志────▶│ NEW 协调存储     │
        │ 运行目录/租约/  │   有序应用     │ 同构条目+同原语  │
        │ 副作用账本/fence│               │                  │
        └────────────────┘               └──────────────────┘
```

### 2.3 数据模型

```text
RunRecord {
  run_id: string
  version: uint64                 # 每次提交 CAS 递增
  steps: map<step_index, StepRecord>
  done: bool
  updated_at_ms: uint64
}
StepRecord {
  step_index: int
  attempt: int
  effect_id: string               # 幂等键 run_id#stepN
  checksum: string                # 副作用结果摘要
  completed_at_ms: uint64
}
Pin {
  generation: OLD | NEW
  run_version: uint64
  checksum: string
  epoch: uint64                   # 发布该 pin 的迁移代际
}
Fence { run_id, epoch }           # 安装后该 run 在 OLD 的业务访问一律拒绝
ChangeEvent { seq, run_id, version, checksum }   # 有序变更日志
```

`RunRecord.checksum()` 对 run_id、version、done 和按序排列的步骤做规范化
SHA-256，作为切换门禁与对账依据。

## 3. 迁移阶段

### P1 双轨期：OLD 写权威，NEW 异步追平

1. 引擎先升级为迁移感知版本，路由初始全部指向 OLD；读写路径不变。
2. 迁移器对 OLD 取一次单点一致快照（参考实现为单锁扫描；生产环境用
   存储提供的事务快照或一致性分页扫描 + 位点之后的 CDC 补齐），幂等
   `import_run` 写入 NEW，并为每个实例发布 OLD pin。
3. 持续消费 OLD 变更日志：事件必须按 `seq` 连续应用，出现序号缺口立即
   中止并告警，绝不跳号；重复事件用 `version` 幂等收敛。
4. 周期对账比较新旧副本的 version/checksum/步骤集合；差异用带版本条件
   的幂等 upsert 修复，root 校验不通过不允许进入 P2。

此阶段没有同步双写：在线写路径只触达 OLD，写延迟和吞吐不被双倍存储
放大，这是 S5 启动速率保护的前提。

### P2 切换期：按实例在步骤边界 repin

`begin_cutover` 推进全局 epoch：

- 此后**新建**运行实例直接准入 NEW（`admit_run` 按阶段路由），不再
  进入待回填集合，回填规模因此有界、不会无限增长。
- 存量实例逐个执行固定五步法（见 4.3），全部完成后 `finish_cutover`
  再次推进 epoch。

### P3 退役期：NEW 唯一权威

所有 pin 指向 NEW，OLD 上每个实例均已安装 fence；校验无未栅栏实例后
OLD 转为只读兜底，观察期结束下线。

## 4. 正确性不变量与论证

### 4.1 不变量清单

| 编号 | 不变量 |
| --- | --- |
| I1 | 一个 `run_id` 在任意时刻只有一个有效 pin，pin 只允许 OLD → NEW 单向移动且 epoch 严格增大 |
| I2 | 业务读取必须携带路由；OLD 上已 fence 的访问抛出 `StaleGenerationError`，存储不返回数据 |
| I3 | repin 前置条件：新旧副本 version 与 checksum 相等、步骤集合相等、两库均无 worker 租约 |
| I4 | 安装 fence 时若仍持有租约则拒绝；fence epoch 只增不减 |
| I5 | 副作用执行前必须在所属存储抢到 `effect_id` 预留；未抢到者只补提交，不再执行副作用 |
| I6 | 运行目录写入全部走 version CAS；CAS 失败者重读后以步骤是否已存在裁决，不覆盖已提交步骤 |
| I7 | CDC 按 seq 连续应用，缺口即中止；切换门禁要求全量实例对账通过 |

### 4.2 为什么不会混代读取（S6）

- worker 与所有业务入口只通过 `Router.route(run_id)` 取得 `Route`，
  Route 内嵌 generation 与该 pin 发布时的 checksum；不存在“先读 A 库
  再读 B 库”的拼装路径。
- repin 顺序固定为：**排水 → 副本校验 → OLD 安装 fence → 发布 NEW pin**。
  fence 之后任何携带旧路由的 OLD 访问在存储边界即被拒绝（`_check_fence`），
  worker 捕获 `StaleGenerationError` 后刷新路由，在 NEW 上整步骤重试。
  业务最终只能看到 NEW 的完整状态，错代结果不出存储边界。
- 单元测试 `test_fenced_old_read_raises_and_worker_retries_on_new`
  与并发压测 `test_concurrent_cutover.py` 验证该路径；基准报告
  `mixed_generation_reads=0`。

### 4.3 为什么处理中实例只能沿已完成步骤继续（S1）

单实例切换五步法：

```text
1. wait_lease_drained：等待 OLD/NEW 上该 run 的 worker 租约全部释放
2. 读取双方副本，校验 version、checksum、步骤集合完全相等
3. OLD.install_fence(run_id, epoch)（持租约时直接拒绝）
4. Router.repin(run_id, NEW, epoch)，新 pin 记录当前 version/checksum
5. 后续 worker 路由到 NEW，从 max(completed steps)+1 继续推进
```

步骤执行期间租约始终被 worker 持有，第 1 步不通过切换就不会发生；
因此切换瞬间运行目录必然停在某个完整步骤（或运行起点）。NEW 副本与
OLD 逐字节同 checksum，worker 在 NEW 上计算的 `next_index` 与在 OLD
上会得到的完全相同，不存在跨库跳过或重放步骤。

### 4.4 为什么重复副作用为零（S2）

worker 的步骤提交流程：

```text
route → acquire_lease → get_run → reserve_effect(effect_id)
      ├─ 预留成功：执行真实副作用，拿到结果 checksum
      └─ 预留失败：副作用此前已执行（崩溃恢复），只重算确定性 checksum
→ 构造 StepRecord → version CAS 提交 → release_lease
```

- `reserve_effect` 是存储条件写原语（生产环境对应 `SET NX`/条件插入/
  Lua CAS），同一 `effect_id` 全局只可能有一个执行者。
- 崩溃发生在副作用之后、提交之前：重试看到预留已存在，跳过执行只补
  提交；测试 `test_crash_between_effect_and_commit_executes_effect_once`
  覆盖。
- 崩溃发生在提交之后：重读发现步骤已存在，直接返回不执行。
- 切换不改变 `effect_id` 命名（不含代际），NEW 与 OLD 的预留互不覆盖；
  由于切换只发生在步骤边界，下一步的预留只会在 pin 指向的库里进行。

### 4.5 存储侧前提

两个存储都必须提供：按 key 的条件写（CAS / `SET NX`）、单点一致快照
或稳定扫描位点、有序变更日志、带 TTL 的租约（参考实现用显式释放，
生产环境租约带超时防 worker 僵死）。这些是 ZooKeeper/etcd/关系库/
主流文档库的通用能力，不依赖分布式事务。

## 5. SLO 预算与容量论证

### 5.1 切换 12 秒预算分解（S3）

切换窗口内每个实例的工作量仅为“租约轮询 + 两次内存读取 + 一次 fence
条件写 + 一次路由发布”，没有数据复制（复制在 P1 已完成）。生产环境
按单实例 p99 延迟与 worker 租约排空时间分解：

| 子阶段 | 预算 | 说明 |
| --- | ---: | --- |
| CDC 尾段排水 | ≤ 2.0 s | P1 持续追平后仅剩窗口内增量，单批顺序应用 |
| 全量对账门禁 | ≤ 2.0 s | checksum 批量比对，可并行分片；失败即中止不发布 |
| 租约排空 | ≤ 5.0 s | 租约 TTL 上限即步骤执行临界区上限，步骤设计要求 < TTL |
| fence + repin 发布 | ≤ 2.0 s | 每实例一次条件写 + 一次路由表更新，批量化推送 |
| 余量 | 1.0 s | 调度与重试抖动 |

参考实现（单机内存存储，无网络）50,000 实例实测切换约 0.99–1.13 s，
单实例 p99 约 0.012 ms；生产网络存储下按上表预算仍在 12 s 内，且切换
耗时只与实例数和单次条件写 RTT 线性相关，可通过分片并行进一步压缩。

### 5.2 5 万实例 6 分钟回填（S4）

回填在 P1 在线进行，可随时暂停/续跑（位点 = CDC seq）。吞吐要求：

```text
50,000 / 360 s ≈ 139 实例/s（含复制 + 校验 + 切换）
```

参考实现端到端约 2.3 s 完成全部 50,000 实例（见
`artifacts/benchmark.json`），余量超过两个数量级；生产环境的瓶颈是
批量写 RTT，按 512–1024 条/批、单批 p99 50 ms 估算，仅复制阶段需要
约 5–10 s，远低于 360 s。回填 worker 限速运行，优先级低于在线流量。

### 5.3 启动速率 55% 保护（S5）

- P1 不做同步双写，新运行的创建路径与迁移前完全相同，理论速率不变；
  仅 CPU/IO 被回填 worker 分享，通过回填限速与独立资源池隔离。
- P2 新运行直接准入 NEW，创建只触达一个库；额外成本是一次路由表写入。
- 基准在切换窗口并发跑启动探针，实测窗口速率/基线速率约 0.63（≥ 0.55），
  探针与切换线程真实竞争同一批锁与存储原语。
- 若线上跌破 55%，第一手段是暂停回填（CDC 位点可续跑），其次是
  缩小切换批量；写请求在短暂屏障内等待而非失败，不产生错误请求。

## 6. 故障处理与回滚

| 故障点 | 行为 | 数据后果 |
| --- | --- | --- |
| 回填/CDC 失败 | 记录位点暂停，修复后续跑；`import_run` 幂等 | 无重复、无缺口 |
| CDC 序号缺口 | 立即中止迁移并告警，停留在 P1 | OLD 仍是唯一权威，业务无感 |
| 对账失败 | 不发布任何 repin，停留在 OLD 路由 | 不产生混代 |
| fence 后 repin 发布失败 | OLD 已拒绝旧代访问，worker 重试时路由仍指 OLD 会收到 fence；控制面重发 repin（幂等，epoch 不变）后在 NEW 成功 | 重试期间请求等待，不返回错代数据 |
| repin 后 NEW 不可用 | 路由支持按 epoch 回滚到 OLD 快照点（OLD fence 保留未删数据），回滚同样走排水 + fence 对称流程 | RPO = 0，OLD 数据在退役观察期前不清理 |
| worker 步骤中崩溃 | 租约 TTL 到期释放；重试走 effect_id 预留判定 | 副作用至多一次 |
| 迁移器进程重启 | 阶段、CDC 位点、pin 表均为持久化控制面状态，启动后按 epoch 恢复 | 无状态迁移器，可多实例热备 |

OLD 存储在 P3 后保留一个完整观察窗口（建议 ≥ 最长业务重试周期）再
清理，保证回滚窗口存在。

## 7. 验收映射

| SLO | 机制 | 自动化验证 |
| --- | --- | --- |
| S1 步骤边界继续 | 租约排水 + 副本校验 + 单向 repin（4.3） | `test_inflight_run_resumes_at_completed_step_boundary`、`tests/test_concurrent_cutover.py`；基准 `cross_store_step_skips=0` |
| S2 零重复副作用 | effect_id 条件预留 + 崩溃补提交（4.4） | `test_crash_between_effect_and_commit_executes_effect_once`、`test_concurrent_workers_never_duplicate_a_step`；基准 `duplicate_side_effects=0` |
| S3 切换 < 12 s | P1 完成复制，切换只做排水/fence/repin（5.1） | 基准 `cutover_ms`，50k 实测 ≈ 1.0 s |
| S4 5 万 < 6 分钟 | 快照批量回填 + 有序 CDC + 可续跑位点（5.2） | `python3 benchmark_migration.py --runs 50000`，实测 ≈ 2.3 s |
| S5 启动速率 ≥ 55% | 无同步双写 + 回填限速 + 新实例直入 NEW（5.3） | 基准 `start_rate_ratio` ≈ 0.63 |
| S6 零混代读取 | 整实例 pin + OLD fence + 错代重试（4.2） | `test_fenced_old_read_raises_and_worker_retries_on_new`；基准 `mixed_generation_reads=0` |

复现命令：

```bash
python3 -m unittest discover -s tests -v
python3 benchmark_migration.py --runs 50000 --json artifacts/benchmark.json
```
