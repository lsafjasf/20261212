# 4-0018 两调度域排队任务移交

本项目实现“运行中执行器”在两个调度域 `old-a` 与 `new-b` 之间移交排队任务的
标准库参考模型，覆盖扩容再平衡、周期抖动和缩容排空。核心目标是：扩缩容与
反复移交期间，已排队任务不丢失、不被两个域重复领取，活动中的任务只由当前
fencing 凭证的持有者完成。

## 硬性契约

| 契约 | 实现/验证方式 |
| --- | --- |
| 任务丢失为 0 | 全局任务台账、终态等待和执行台账按 6000 个 ID 对账 |
| 重复执行为 0 | 领取 CAS + 单调 fence/token + 完成凭证校验；执行账本记录每个 ID 次数 |
| 移交不超过 5 秒 | 移交临界区只移动堆引用并 `heapify`，报告记录墙钟耗时 |
| 领取 p99 ≤ 150 ms | 真实线程压测记录 `enqueued_at -> claimed_at` 并计算分位 |
| 低优最多延后 10 秒 | 低优任务到 `enqueued_at + 10s` 后提升到最高调度序；另有确定性事件仿真 |
| 活动任务不重复执行 | 移交只选择 `QUEUED` 任务；`CLAIMED` 任务保留原 claim，不进入任何域队列 |

最近一次机器上的完整结果由 `scripts/verify.py` 写入
`artifacts/verification.md` 与 `artifacts/verification.json`；默认参数与历史
验收口径一致：6000 任务、每域 4 worker、2000 初始积压、2000 流式任务、
2000 缩容积压、10 次 20 ms 抖动移交、seed `40018`。

## 快速运行

```bash
make verify          # 运行 unittest，再运行 6000 任务压测并生成验收报告
make test            # 仅运行 tests/
make bench           # 仅运行默认压测，写 artifacts/benchmark.json
make quick           # 运行 300 任务小冒烟
python3 scripts/benchmark.py --quick
```

也可以直接使用标准库，无需安装第三方依赖：

```bash
python3 -m unittest discover -s tests -v
python3 scripts/benchmark.py
python3 scripts/verify.py
```

## 目录结构

- `handoff/model.py`：任务状态、优先级、claim 凭证和移交报告模型。
- `handoff/scheduler.py`：`HandoffScheduler` 线性化台账、优先级堆、CAS 领取、
  fencing 完成校验、原子批量移交，以及真实线程 `WorkerPool`。
- `handoff/metrics.py`：插值分位和延迟汇总。
- `handoff/simulation.py`：80 个 0.2 s 高优任务 + 1 个低优任务的 10 秒边界仿真。
- `handoff/benchmark.py`：扩缩容/抖动场景、执行账本、检查项和 JSON 报告装配。
- `scripts/benchmark.py`：压测 CLI。
- `scripts/verify.py`：测试 + 压测 + Markdown/JSON 验收报告入口。
- `tests/test_scheduler.py`：CAS、fencing、活跃任务保护、幂等移交、老化边界和并发场景。
- `artifacts/`：本次运行生成的测试日志、压测 JSON 和验收报告。

## 协议设计

### 1. 单一线性化点

`HandoffScheduler` 用一把可重入条件锁保护任务表、两个域的优先级堆、活跃
claim 和移交记录。提交、领取、完成和移交都在该锁内改变状态；worker 的实际
业务处理在锁外执行，因此不会把任务处理时间计入临界区。

### 2. 单次领取 CAS

每个任务只有 `QUEUED -> CLAIMED` 一次合法转换。worker 在锁内从域堆顶选择
任务并弹出，同时把 `fence` 加一、生成随机 `token` 和 `ClaimToken`。其他
worker 再调用领取时，该任务已不在堆中且状态为 `CLAIMED`，不可能第二次拿到
同一任务。

完成时必须回传同一个 `ClaimToken`；调度器比较任务当前 claim、fence 和 token。
旧 worker、重试请求或伪造凭证都会收到 `StaleClaimError`，不能把任务再次置为
完成或触发后续状态迁移。

### 3. 原子批量移交

一次 `handoff(source, target)` 在同一临界区内：

1. 刷新因 10 秒老化而变化的优先级键；
2. 遍历源域堆，只接受状态仍为 `QUEUED` 且 `owner_domain == source` 的任务；
3. 修改任务归属并把新堆项加入目标域；
4. 清空源堆中的已移动项并对目标堆 `heapify`；
5. 写入带 ID 和耗时的 `HandoffReport`，唤醒目标域 worker。

因为移动、归属更新和目标堆可见性都在同一把锁内，并发领取要么在移交前从源域
取走任务，要么在移交后从目标域取走任务，不会看到“两边都在队列里”或“两边都
不在队列里”的中间态。显式 `handoff_id` 还保证平台重试同一移交请求时返回同一
报告，不会重复搬移。

### 4. 活动任务保护

已领取任务不在任何队列堆中。缩容 `drain` 和周期性 churn 只搬运排队任务；正在
执行的任务继续由原域 worker 持有，直到业务处理结束并通过 fencing 校验完成。
因此扩缩容不会中断活动任务，也不会让新域重新领取它。

### 5. 优先级老化

堆排序键为 `(当前有效优先级, 全局序号, 任务 ID)`。`LOW` 任务等待达到
10 秒后，有效排序级别变为 `-1`，即优先于普通 `HIGH`/`NORMAL` 任务；下一次
领取或移交前会重建受影响堆。确定性仿真用虚拟时钟验证：80 个高优任务每个
占用单 worker 0.2 秒，t=10 正好是第 50 个服务槽边界，低优任务在该时刻被
提升并领取，`queue_wait_s = 10.0`。

## 性能口径

压测中的延迟均使用 `time.perf_counter()` 单调时钟：

- 领取延迟：`task.claimed_at - task.enqueued_at`；
- 完成延迟：`task.completed_at - task.enqueued_at`；
- 移交耗时：`handoff()` 从调用开始到临界区提交完成的墙钟时间；
- p99 使用线性插值分位，报告同时给出 p50/p95/max 和按提交阶段的分布。

场景时间线为：先向 `old-a` 提交 2000 个初始任务并启动每域 4 个真实线程；
创建 `new-b` 后执行一次 `rebalance`；随后 10 轮、每轮间隔 20 ms，交替方向
提交 200 个流式任务并执行 churn 移交；最后向 `old-a` 提交 2000 个缩容任务并
执行 `drain -> new-b`。总计恰好 12 次移交和 6000 个任务。

## 范围说明

这是单进程、真实线程的调度协议与可重复压测实现，聚焦题面要求的移交线性化和
SLO 验证；任务负载为无外部 IO 的可计数处理器。若部署到多进程或跨机器，需要
把中央台账替换为持久化共识/事务存储，并把 fencing token 传递到实际执行端；
本仓库的状态机和移交顺序可直接作为该适配层的协议模型。
