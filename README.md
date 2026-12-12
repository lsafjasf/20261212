# 动态内存上限协商

本仓库实现一套可执行的任务进程动态内存上限协商内核：多个工作负载共享同一个
不可突破的全局硬上限，通过空闲额度转移、低优先级暂停和检查点回收在线重分配
配额，不需要重启任务。实现仅使用 Python 标准库，并附带单元测试、真实线程
并发压测、Linux 进程信号/`prlimit` 桥接和机器可读 SLO 报告。

完整协议证明、SLO 预算分解和 cgroup v2 生产映射见 [`DESIGN.md`](DESIGN.md)。

## 验收对照

最近一次 `./scripts/verify.sh`（Python 3.14、Linux）生成
[`artifacts/memory-negotiation-benchmark.json`](artifacts/memory-negotiation-benchmark.json)，
总报告 `passed=true`，退出码为 0。

| 需求门禁 | 实测结果 | 覆盖位置 |
| --- | ---: | --- |
| 超额请求拒绝率 `< 0.1%` | `40 / 100000 = 0.04%`；40 个是故意注入且大于全局硬顶的不可能请求，99,960 个合法请求全部接受，合法请求终态拒绝为 0 | `memory_negotiation/benchmark.py`、`tests/test_benchmark.py` |
| 已确认任务丢失为 `0` | `lost_confirmed_tasks=0`；任务记录不删除，抢占只暂停并写检查点，恢复后重建租约 | `tests/test_coordinator.py::test_preemption_pause_budget_and_checkpoint_restore` |
| 调整 `5s` 内收敛 | 最坏 4 GiB 单 donor 检查点的保守模型为 `4.110s`；100k 电池协商 p99 模型时间 `0.055s`，最新报告锁内核最大墙钟约 `0.0136s` | `run_slo_scenarios()`、报告 `scenarios` |
| 低优先级暂停 ≤ `30s` | 虚拟时钟在 `29.999s` 不恢复、`30.000s` 看门狗恢复；`max_pause_seconds=30.0` | `test_preemption_pause_budget_and_checkpoint_restore` |
| 硬上限不可突破 | `hard_violations=0`、审计 `violations=[]`；不变量为 `Σ limit ≤ H` 且 `active ≤ limit` | `MemoryCoordinator.verify_invariants()` |
| 并发安全 | 16 线程、4,000 次分配/释放和 200 次限额协商，`error_count=0`、零违例，最新报告耗时约 `0.142s` | `run_concurrency_check()`、`tests/test_process_adapter.py` |

此外，一次 50,000 步随机状态机压测混合分配、释放、限额调整、抢占、暂停看门狗
和检查点恢复，结束时审计仍无违例。

## 快速验证

```bash
# 11 个 unittest：协议、生命周期、队列、并发、真实子进程信号
python3 -m unittest discover -s tests -v

# 100,000 请求完整 SLO 基准，写入 artifacts/
python3 benchmark_memory_negotiation.py

# 等价的常用入口
python3 benchmark.py

# 一键执行编译、测试和完整基准
./scripts/verify.sh

# 小规模冒烟
python3 benchmark_memory_negotiation.py --quick --output /tmp/memory-negotiation-quick.json
```

常用参数：

```bash
python3 benchmark_memory_negotiation.py \
  --requests 100000 \
  --seed 4007 \
  --profile full \
  --output artifacts/memory-negotiation-benchmark.json
```

任一硬门禁失败时，基准 CLI 返回非零退出码。

## 使用示例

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

print(grant.negotiation.new_limit_bytes)
print(grant.negotiation.preempted_tasks)
print(coordinator.verify_invariants().to_dict())
```

需要显式排队时使用 `request_limit(..., enqueue=True)`，随后在任务释放内存后调用
`reconcile()`。低优先级任务被抢占时会进入 `PAUSED` 并生成 `Checkpoint`；
`reap_pauses()` 保证 30 秒预算到期恢复，`restore_checkpoint()` 在容量重新可用后
恢复内存租约。

连接真实 Linux 进程时，可使用 `LinuxProcessAdapter` 绑定 PID：动态限额通过
`resource.prlimit(RLIMIT_AS)` 下发，暂停/恢复发送 `SIGSTOP`/`SIGCONT`。
精确 RSS/cgroup 硬限制的生产实现建议按 [`DESIGN.md`](DESIGN.md) 第 6 节映射到
cgroup v2 `memory.max`。

## 目录

- `memory_negotiation/coordinator.py`：线程安全协商内核、原子计划、队列、暂停和审计。
- `memory_negotiation/benchmark.py`：100k 请求验收、确定性 SLO 场景和并发压测。
- `memory_negotiation/process_adapter.py`：Linux PID、`prlimit` 与信号桥接。
- `memory_negotiation/models.py`：领域模型、优先级和保守计时策略。
- `tests/`：11 个测试，包含真实 `sleep` 子进程的暂停/限额验证。
- `benchmark_memory_negotiation.py`：基准 CLI。
- `scripts/verify.sh`、`Makefile`：一键验证入口。
- `artifacts/memory-negotiation-benchmark.json`：最新机器可读报告。

## 实现边界

基准内核在单进程内用锁模拟线性化协调；`convergence_seconds` 包含保守的网络往返和
检查点计时模型，不代表真实 cgroup/共识系统的完整延迟。生产部署应将同一协议映射
到 etcd/Raft 或 cgroup v2，并在目标环境复测 5 秒收敛和 30 秒暂停预算。
