# 运行时代际冻结回调注册表

面向后台通知回调的异步注册表，支持业务租户在退出过程中停止接收新回调，
同时排空已接受的通知。实现仅依赖 Python 标准库（`asyncio`），每个租户拥有
独立的派发任务、优先级队列和状态锁，因此单个租户的冻结不会拖慢健康租户。

## 验收结果

`python3 -m benchmarks.freeze_stress --cycles 500` 实测：

| 指标 | 要求 | 实测 |
| --- | ---: | ---: |
| 冻结/恢复轮数 | 500 / 500 | 500 / 500 |
| 跨代回调 | 0 | 0 |
| 已接受通知送达率 | 100% | 100% |
| 状态收敛（封口 + 恢复） | ≤ 6 s | ≤ 0.1 ms |
| 低优先级最大延后 | ≤ 12 s | ≤ 7 ms |
| 健康租户 p99 | ≤ 140 ms | ≈ 1.3 ms |
| 冻结窗口拒绝新回调 | 500 / 500 | 500 / 500 |

测试与压测均可重复运行，具体命令见文末。

## 状态机

```text
ACTIVE --freeze()--> FREEZING --drain pending==0--> FROZEN --resume()--> ACTIVE
   gen=N                 sealed                       gen=N              gen=N+1
```

- `ACTIVE`：接受当前代际的新通知。
- `FREEZING`：已在租户锁内封口，不再接受新通知；继续派发已接受的队列和在途回调。
- `FROZEN`：所有已接受通知已完成，允许恢复。
- `resume()` 只有在 `FROZEN` 且 `pending == 0` 时才会把代际加一并重新激活。

## 核心语义

- **代际租约**：`create_tenant()` 和 `resume()` 返回 `TenantLease(tenant_id, generation)`。
  提交、冻结、恢复和重新注册都必须携带匹配的租约。旧租约在换代后提交会得到
  `StaleGenerationError`。
- **冻结线性化**：`freeze()` 在租户条件锁内由 `ACTIVE` 切换到 `FREEZING`。
  锁前已接受的通知计入送达；锁后被拒绝。`FreezeReport.queued_at_seal` 和
  `in_flight_at_seal` 给出封口瞬间的快照。
- **排空语义**：通知在接受时捕获回调、代际、时间和优先级。`freeze()` 等待
  `pending == 0` 才进入 `FROZEN`，因此不会丢下已接受的工作。
- **跨代隔离**：派发前再次校验通知代际；恢复前必须排空。旧代际通知不可能在
  新代际激活后被派发，`metrics.cross_generation_callbacks` 应始终为 0。
- **送达**：成功回调计入 `delivered`；异常按租户配置重试，最终失败通过
  `DeliveryReceipt.wait()` 抛出并计入 `failed`。达到重试上限仍未成功的通知不会被
  伪装成已送达。
- **低优先级预算**：高/普通优先于低优先级；低优先级接近
  `low_priority_max_delay` 时自动提升，避免被持续高优先级流量饿死。
- **租户隔离**：注册表只有短暂的租户表锁；派发、排空和冻结都在各自租户任务中
  完成，因此健康租户的延迟不受退出租户影响。

6 秒收敛指标对应“封口后不再接受新工作”和“恢复后重新激活”；完成已接受通知的
排空时间受低优先级 12 秒预算约束。`FreezeReport` 分别暴露 `seal_ms`、`drain_ms`
和总时长，便于区分这两类 SLO。

## 使用示例

```python
import asyncio
from callback_registry import (
    CallbackRegistry,
    FrozenTenantError,
    Priority,
    StaleGenerationError,
)


async def handler(notification):
    print(notification.tenant_id, notification.generation, notification.payload)


async def main():
    async with CallbackRegistry() as registry:
        lease = await registry.create_tenant("tenant-a", handler)

        receipt = await registry.submit(lease, {"order": 42}, Priority.HIGH)
        await receipt.wait()  # 成功或抛出最终回调异常

        report = await registry.freeze(lease)
        print(report.generation, report.seal_ms, report.drain_ms)

        try:
            await registry.submit(lease, {"late": True})
        except FrozenTenantError:
            pass  # 封口后不再接受新回调

        resumed = await registry.resume(lease, handler)
        try:
            await registry.submit(lease, {"stale": True})
        except StaleGenerationError:
            pass  # 旧代际租约已失效

        await registry.submit(resumed.lease, {"current": True})


asyncio.run(main())
```

## 主要配置

`TenantConfig` 按租户设置：

| 字段 | 默认值 | 含义 |
| --- | ---: | --- |
| `max_pending` | 10000 | 已接受但未完成的通知上限 |
| `max_attempts` | 3 | 回调最大尝试次数 |
| `retry_backoff` | 0.01 s | 指数退避基数 |
| `low_priority_max_delay` | 12 s | 低优先级延后预算 |
| `low_priority_promotion_margin` | 0.25 s | 低优先级提前提升窗口 |
| `freeze_timeout` | 12 s | 排空超时，超时抛 `TransitionTimeoutError` |
| `resume_timeout` | 6 s | 恢复状态收敛超时 |

## 测试与压测

```bash
python3 -m unittest discover -s tests -v
python3 -m benchmarks.freeze_stress --cycles 500
```

`tests/test_acceptance.py` 固化了 500 轮冻结/恢复验收；
`tests/test_registry.py` 覆盖封口拒绝、在途排空、旧租约拒绝、优先级老化、
慢租户隔离和失败重试路径。压测失败时进程退出码为 1，并输出未满足的指标。

## 代码结构

- `callback_registry/registry.py`：注册表、租户状态机、独立派发循环。
- `callback_registry/models.py`：租约、通知、回执、快照和配置。
- `callback_registry/metrics.py`：送达、跨代、收敛和延迟分位数统计。
- `benchmarks/freeze_stress.py`：500 轮多租户验收压测。
- `tests/`：标准库 `unittest` 测试，无第三方依赖。

## 边界与假设

本实现是单进程内存注册表：回调需保证幂等（重试语义为至少一次）；进程崩溃不会
保留队列；回调不应阻塞事件循环；回调内也不要同步等待自身租户的 `freeze()`，
否则会等待自己完成。生产环境若需要跨进程持久化，可在 `submit()` 接受点之后接入
持久队列，但代际租约、封口线性化和恢复前排空的不变式应保持不变。
