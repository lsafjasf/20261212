# 动态内存上限协商设计

本仓库用 Python 标准库实现一个可执行的任务进程内存配额协商内核。多个工作负载
向同一个 `MemoryCoordinator` 注册并持有整数字节粒度的内存租约；配额调整通过
“ dry-run 计划 + 锁内原子提交”完成，任务进程无需重启即可获得新的动态上限。

## 1. 需求与验证映射

| 需求 | 设计保证 | 可执行证据 |
| --- | --- | --- |
| 多工作负载不重启重分配额度 | `request_limit()` / `allocate()` 在线提交新 `limit_bytes` 和单调 `generation`；可选 `CoordinatorProcessBridge` 下发 `prlimit` 或 cgroup `memory.max` | `tests/test_coordinator.py::test_idle_headroom_transfer_is_atomic`、`tests/test_process_adapter.py` |
| 超额请求拒绝率 < 0.1% | 优先使用全局空闲和 donor 空闲额度；仍不足时暂停低优先级任务并检查点回收；只有超过任务绝对上限或全局硬顶的请求才终态拒绝 | 100,000 请求基准：40 个超过硬顶的不可能请求，拒绝率 `0.0004` |
| 已确认任务丢失为零 | 已注册任务和确认标记永不删除；抢占只 `PAUSED` + 创建 `Checkpoint`，不销毁任务；恢复时重建租约 | `test_preemption_pause_budget_and_checkpoint_restore`；基准 `lost_confirmed_tasks=0` |
| 调整 5 秒内收敛 | 一次中心计划和一轮并行协商；保守计时模型中 4 GiB 单 donor 检查点最坏为 `4.110 s` | `run_slo_scenarios()`，`artifacts/memory-negotiation-benchmark.json` |
| 低优先级可暂停 30 秒 | 每个任务的 `pause_budget_seconds` 构造和注册时都限制在 `(0, 30]`；`reap_pauses()` 到点恢复 | 虚拟时钟断言 `1029.999` 不恢复、`1030.0` 恢复，`max_pause_seconds=30.0` |
| 硬上限不能突破 | `Σ limit ≤ hard_capacity`、每任务 `active ≤ limit ≤ max ≤ hard`；提交前后均可审计 | `audit()` / `verify_invariants()`；11 个测试和 5 万步随机状态机压测零违例 |

## 2. 组件结构

```text
memory_negotiation/
  models.py            # Priority、Task、Allocation、Checkpoint、结果和计时策略
  clock.py             # time.monotonic 时钟与可复现 VirtualClock
  errors.py            # 参数错误、可重试/终态配额拒绝、不变量错误
  coordinator.py        # 注册、租约、计划器、原子提交、队列、暂停看门狗、恢复和审计
  benchmark.py          # 100k 请求负载、确定性 SLO 场景、真实线程并发压测
  process_adapter.py   # 可选 Linux PID 桥：RLIMIT_AS、SIGSTOP/SIGCONT
benchmark_memory_negotiation.py  # CLI，输出 artifacts/memory-negotiation-benchmark.json
tests/                 # unittest 覆盖协议、生命周期、并发和真实子进程信号
scripts/verify.sh      # compileall + unittest + 全量基准
```

核心内核只依赖 Python 标准库，所有字节数使用整数，避免浮点记账误差。

## 3. 不变量

设全局硬上限为 `H`，任务 `i` 的动态限额为 `L_i`，配置的绝对上限为 `M_i`，
活动内存租约之和为 `A_i`：

1. `0 ≤ L_i ≤ M_i ≤ H`。
2. `Σ_i L_i ≤ H`。
3. `A_i ≤ L_i`。
4. `Σ_i A_i ≤ Σ_i L_i ≤ H`，因此任何已提交的活动内存都不可能突破全局硬顶。
5. 被检查点的分配从 `A_i` 中移除，但 `Allocation` 与 `Checkpoint` 记录保留；
   恢复时创建新的活动分配，并把旧记录标记为 `RESTORED`。
6. 暂停时长不得超过任务预算；默认和最大允许值均为 30 秒。
7. 协调器不提供删除已确认任务的接口；基准和审计以注册 ID 集合校验任务不丢失。

所有状态变更都在同一个 `threading.RLock` 内完成。计划器先在当前状态上做纯计算，
生成包含传输和检查点选择的 `_QuotaPlan`；只有计划可行时才调用
`_apply_plan_locked()`。因此失败的协商不会留下半提交的限额、暂停或检查点。

## 4. 协商算法

当任务 `r` 请求把限额从 `L_r` 提高到 `T` 时：

1. 校验 `0 < T ≤ M_r` 且 `T ≤ H`。
2. 计算缺口 `Δ = T - L_r`。
3. 使用全局未分配额度 `F = H - Σ L_i`，先拨付 `g = min(Δ, F)`。
4. 按 `(priority ASC, task_id ASC)` 遍历 donor，优先转移其未使用额度
   `D_i = L_i - A_i`：
   `x = min(剩余缺口, D_i)`，然后 `L_i -= x`、`L_r += x`。
5. 若仍有缺口，只允许 `P_i < P_r` 且 `preemptible=True` 的低优先级 donor 被抢占。
   对每个 donor：
   - 先进入 `PAUSED` 并设置 `paused_at` 与 `pause_deadline = now + budget`；
   - 按分配大小升序选择活动租约，累计到覆盖所需回收量；
   - 创建 `Checkpoint`，把选中的 `Allocation` 标记为 `CHECKPOINTED`，并从活动计数扣除；
   - 将由检查点支撑的额度转移给请求者；新 donor 限额仍不小于剩余活动租约。
6. 若所有合法来源仍不能覆盖缺口，计划返回 `insufficient_reclaimable_capacity`，
   不修改状态；显式限额请求进入按 `(-priority, sequence)` 排序的队列，
   后续释放或 `reconcile()` 时重试，超过队列截止时间才终态拒绝。

降低限额只允许在 `T ≥ A_r` 时直接提交；若当前活动内存高于目标，必须先检查点回收，
不能通过强行改写限额造成记账越界。

## 5. SLO 预算与测量口径

确定性基准使用保守计时参数：单次协商往返 `0.05–0.10 s`，提交开销 `0.005–0.01 s`，
检查点吞吐按 `1 GiB/s` 估算，多个 donor 的检查点按并行扇出取最大单 donor 字节数。
最坏场景让一个低优先级 donor 检查点 `4 GiB`：

```text
convergence = 0.10 s RTT + 0.01 s commit + 4 GiB / 1 GiB/s
            = 4.11 s < 5 s
```

100,000 请求电池中，21,834 次请求触发了限额协商；协调器内实际墙钟
`max_wall_negotiation_seconds` 约为毫秒级。报告中的 `convergence_seconds`
是包含协议往返和检查点模型的保守收敛时间，不是仅测锁内函数执行时间。

拒绝率分母是全部客户端请求。基准按 `0.0004` 比例注入 40 个
`bytes > H` 的不可能请求；这些请求在任何合法调度下都不能被接受，因此终态拒绝
40 次，比率 `40 / 100000 = 0.0004 < 0.001`。其余 99,960 个合法请求全部接受；
运行期的可重试背压由负载驱动的回收和排空循环重试，最终
`valid_terminal_rejections=0`、`unresolved_pending=0`。

暂停边界由两层保证：配置层拒绝大于 30 秒的预算；运行层 `reap_pauses()`
在截止时间把任务恢复并记录恰好 30 秒的暂停时长。真实 Linux 适配层另外发送
`SIGSTOP`/`SIGCONT`，因此低优先级任务在生产映射中是被冻结而不是被杀死。

## 6. 生产部署映射

参考内核是单进程线性化协议模型；生产环境可把同一状态机映射到真实任务系统：

- 全局 `H` 对应容器或 cgroup v2 根目录的 `memory.max`，并为内核页表、
  page cache 和运行时保留安全余量。
- 每个任务进程对应一个委托 cgroup 或 systemd scope，`Task.max_limit_bytes`
  对应该任务的绝对 `memory.max`；协调器提交的 `L_i` 是动态软/硬配额。
- 提交顺序应先在共识存储中追加带 `request_id` 和 `generation` 的配额事务，
  再写各任务 cgroup；若某个进程写入失败，控制循环从协调器快照和事件日志
  重放，不允许绕过协调器单独放大限额。
- 抢占消息由任务 agent 应答：收到暂停请求后停止新分配、刷新可丢弃缓存、
  把必要状态写入检查点并返回 `checkpoint_bytes`；协调器只有在收到检查点
  确认后才提交额度转移。
- `memory_negotiation/process_adapter.py` 提供本机最小桥接：
  `resource.prlimit(RLIMIT_AS)` 动态设置虚拟地址空间软上限，
  `SIGSTOP/SIGCONT` 实现暂停/恢复。它适合本地演示和进程级测试；
  精确 RSS/页缓存约束应使用 cgroup v2。
- 协调器不可用时，任务继续使用最后一个已提交限额，不自动放宽；
  已确认任务不得因协商超时被 kill。30 秒暂停看门狗只触发恢复或重新协商，
  任务状态和检查点始终保留。

## 7. API 速览

```python
from memory_negotiation import MemoryCoordinator, Priority
from memory_negotiation.models import MiB

coordinator = MemoryCoordinator(16 * 1024 * MiB)
coordinator.register_task(
    "high-worker",
    768 * MiB,
    priority=Priority.HIGH,
    max_limit_bytes=4096 * MiB,
)
coordinator.register_task(
    "low-worker",
    102 * MiB,
    priority=Priority.LOW,
    max_limit_bytes=1024 * MiB,
)

coordinator.allocate("low-worker", 96 * MiB, request_id="low-lease-1")
grant = coordinator.allocate("high-worker", 1024 * MiB, request_id="high-burst")

# grant.negotiation 包含新限额、转移字节、检查点字节、被暂停任务和收敛估计。
coordinator.release_allocation("high-burst")
coordinator.reap_pauses()
report = coordinator.verify_invariants()
```

显式队列协商：

```python
result = coordinator.request_limit(
    "worker", 2 * GiB, request_id="limit-change-1", enqueue=True
)
results = coordinator.reconcile()
```

## 8. 验证与复现

```bash
python3 -m unittest discover -s tests -v
python3 benchmark_memory_negotiation.py --requests 100000 \
  --output artifacts/memory-negotiation-benchmark.json
./scripts/verify.sh
make verify
```

小规模快速检查：

```bash
python3 benchmark_memory_negotiation.py --quick --output /tmp/memory-negotiation-quick.json
```

基准退出码为 0 当且仅当总报告通过：拒绝率严格低于 `0.001`、合法请求无终态失败、
无未排空 pending、确认任务丢失为 0、审计无违例、保守收敛时间不超过 5 秒、
暂停不超过 30 秒，并且真实线程并发压测无错误。

## 9. 模型边界

- 核心基准在单进程内用锁模拟线性化协调；不含真实网络 RTT、共识复制和 cgroup
  写入延迟。收敛数字使用明确的保守计时模型，生产部署应在目标环境复测。
- `RLIMIT_AS` 限制虚拟地址空间，不等同于 RSS 或 cgroup 内存；生产硬上限以
  cgroup v2 `memory.max` 和内核 OOM 策略为最终执行点。
- 检查点成本在基准中按字节/带宽估算；真实任务应报告可检查点集合和落盘延迟，
  并把该延迟纳入 5 秒控制预算或采用增量检查点。
- 当前实现面向 Linux 进程语义；协调内核本身可在任意 Python 3.10+ 环境运行。
