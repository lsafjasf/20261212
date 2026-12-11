# Adaptive index priority

前台写与后台索引共享同一块磁盘时，这个项目提供一种可验证的动态优先级策略：

- 前台写 p99 目标：`120 ms`
- 索引追赶速度下限：基线的 `60%`
- 索引积压硬上限：`1,000,000`
- 单次索引暂停上限：`300 s`，到点后强制执行一个服务窗口

项目包含纯策略控制器、加权公平磁盘调度器和确定性仿真器，不依赖第三方库。

## 策略

控制器每 `10 ms` 读取一次前台 p99、最早写请求等待时间和索引积压，输出索引可使用的磁盘份额：

1. **稳态**：索引至少获得 `index_share_floor`。默认基率为 `600 items/s`，60% 即 `360 items/s`；按每项 `0.5 ms` 计算，对应 18% 磁盘时间。
2. **追赶**：积压超过容量的 25% 后逐步提高索引份额，最高 75%。
3. **前台保护**：p99 或最早写等待超过 SLO 的 75% 时，索引份额降为 0，让前台独占磁盘。
4. **防饿死**：连续保护接近 `300 s` 时，控制器提前留出调度余量，强制索引获得至少 50% 磁盘份额并持续 2 秒。之后若前台仍然紧张，才允许开始下一次暂停。

磁盘仲裁使用带固定 finish tag 的加权公平队列。索引批处理开销很小，因此一次前台保护切换不会让单个大索引任务长期占用磁盘。索引队列达到 `1,000,000` 时，新的低优先级索引项会被拒绝或由上游合并，而不是阻塞前台写。

## 运行

需要 Python 3.11+，直接使用源码：

```bash
PYTHONPATH=src python3 -m adaptive_index --scenario balanced --check
PYTHONPATH=src python3 -m adaptive_index --scenario burst
PYTHONPATH=src python3 -m adaptive_index --scenario starvation
PYTHONPATH=src python3 -m adaptive_index --scenario backlog-cap
PYTHONPATH=src python3 -m adaptive_index --scenario balanced --json
```

`--check` 在 p99、追赶速度、积压上限或暂停上限任一不满足时返回状态码 2。

典型 `balanced` 结果：

```text
write p99: 93.74 ms (SLO 120 ms, 0 breaches)
index catch-up: 598.6 items/s (99.8% of baseline, floor 360.0 items/s)
index backlog: max 900,000 (limit 1,000,000), 540,860 remaining, 0 rejected
max index pause: 0.553 s (limit 300 s)
```

`starvation` 场景故意让前台写入单独接近磁盘上限。此时不可能同时满足写 p99 和索引 60% 追赶速度，控制器选择保护前台，但仍会每 300 秒强制索引前进，避免永久停顿。

## 测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

测试覆盖 p99 分位统计、60% 份额下限、积压增长时的追赶、前台保护、300 秒防饿死、积压硬上限和仿真确定性。

## 集成接口

实际存储进程可复用以下接口：

```python
from adaptive_index import AdaptivePriorityController, PriorityConfig

controller = AdaptivePriorityController(PriorityConfig())

# 每次前台写完成时
controller.observe_write(latency_ms, now_s)

# 每个控制周期
decision = controller.decide(
    now_s=now_s,
    backlog=index_queue.depth,
    oldest_write_ms=write_queue.oldest_wait_ms,
)
disk_arbiter.set_index_share(decision.index_share)
```

前台写完成延迟应包含排队时间，而不只是设备服务时间。索引队列必须实现硬上限；达到上限后应拒绝或合并低优先级索引项，不能反向阻塞前台写。

## 可行性边界

策略无法突破物理磁盘容量。若前台写入单独已经超过磁盘能力，或“前台需求 + 60% 索引基线”持续大于磁盘能力，则写 p99 与索引追赶下限无法同时成立。生产环境应在该边界启用前台准入控制、合并索引更新或扩容磁盘。`balanced` 和 `burst` 场景验证的是容量允许时四项约束可以同时成立。
