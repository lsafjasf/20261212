# 重试资源预留执行器

该模块解决外部调用失败后的补偿重试挤占首轮请求的问题。首轮与重试共享
物理 worker，但重试拥有独立预留槽位和独立预算；首轮始终保有保底容量，
低优先级重试可以被延后，但预算、队列和延迟堆都有硬上限。

## 核心机制

### 1. 预留槽位不变量

设总槽位为 `N`，重试预留为 `R`：

- 首轮永远可以使用至少 `N-R` 个槽位；
- 重试最多使用 `R` 个槽位；
- 没有就绪重试时，首轮可以临时借用空闲的 `R` 个槽位，提高利用率；
- 一旦有重试等待，首轮不再继续借用；被借用的槽位会在当前 attempt
  结束后归还，归还时间受 `AttemptTimeout` 约束。

因此重试洪峰不能反向压缩首轮的保底并发。`internal/executor/reservation.go`
集中维护该不变量，`TestRetryDoesNotBlockGuaranteedFirstRoundSlots` 在真实
并发下验证“重试占住预留槽时，首轮仍有保底并发”。

### 2. 有界重试预算

预算是一个没有后台补充的令牌桶：

- 每次首轮成功奖励 `RefillPerSuccess` 个令牌；
- 每次安排重试消耗 `CostPerRetry` 个令牌；
- 令牌数永远不会超过 `MaxTokens`；
- 无法取得令牌的补偿立即终止并计入 `RetryRejected`。

预算绑定健康的实际流量，而不是失败重试本身，避免“失败 -> 重试 -> 更多
失败”的正反馈。队列、延迟堆和预算三者同时设上限，内存不会随重试积压
无限增长。

### 3. 低优先级延后

重试使用等抖动指数退避：

```text
ceiling = min(base * 2^(attempt-1), MaxRetryDelay)
delay   = ceiling/2 + random[0, 1) * ceiling/2
```

`MaxRetryDelay` 被硬性限制在 20 秒以内。延迟重试存放在有界最小堆中，
到期后才进入重试队列。

### 4. 首轮延迟保护

- `Submit` 不阻塞；首轮队列满时立即返回 `ErrQueueFull`，调用方可以快速
  降级，而不是无限排队；
- 每个 attempt 都有 `AttemptTimeout`，慢外部调用不能永久占用槽位；
- 首次 attempt 延迟从 `Submit` 入队开始统计，包含队列等待，口径保守。

## 默认配置

| 参数 | 默认值 |
| --- | --- |
| 总槽位 | 64 |
| 重试预留槽位 | 16 |
| 首轮队列 / 重试队列 | 2048 / 1024 |
| 延迟重试堆上限 | 2048 |
| 最大 attempt 数 | 6 |
| 单 attempt 超时 | 120 ms |
| 基础重试退避 | 25 ms |
| 最大重试延后 | 20 s |
| 预算上限 / 初始值 | 256 / 128 |
| 每次首轮成功补充 | 0.5 |

首轮保底并发为 `64-16=48`。默认配置适合约 2000 rps、20% 外部失败率的
工作负载；更高吞吐或更高失败率应按下面的公式重新规划容量和预算。

## 验证结果

运行：

```bash
go test -race ./...
go run ./cmd/executor-sim
```

在本机 20 核、默认 6 秒、2000 rps、20% 失败率、1% 慢尾（60-100 ms）的
负载下，连续三轮的结果：

| 指标 | 目标 | 实测 |
| --- | --- | --- |
| 重试成功率 | >= 99% | 99.95% - 100% |
| 首轮 p99 | <= 150 ms | 63 ms |
| 堆内存峰值 | <= 384 MiB | 3.1 MiB |
| 进程 `Sys` 峰值 | <= 384 MiB | 13 - 18 MiB |
| 预算令牌 | <= 256 | 254 - 256 |
| 最大重试延后 | <= 20 s | 20 s 硬上限 |

模拟器会用 `debug.SetMemoryLimit(384 MiB)` 设置 Go 软内存上限，并在
退出时对 p99、重试成功率、堆/进程内存和预算上限逐项判定；任一失败返回
非零退出码。

常用参数：

```bash
go run ./cmd/executor-sim \
  -duration=10s -rps=3000 -workers=96 -retry-workers=24 \
  -failure=0.25 -slow=0.01 -max-attempts=6
```

## 容量与预算估算

设首轮失败率为 `p`、最大 attempt 数为 `k`，则每个失败任务期望产生的
重试次数约为：

```text
p + p^2 + ... + p^(k-1) = p * (1-p^(k-1)) / (1-p)
```

稳定状态下，每次首轮成功补充的令牌必须覆盖对应重试消耗。例如 20% 失败、
6 次 attempt 时，每个首轮成功约对应 `0.3125` 次重试，默认补充 0.5 有
余量；失败率接近 30% 时可将 `RefillPerSuccess` 提高到 0.75，同时保持
`MaxTokens` 固定。

重试吞吐上限约为：

```text
retry_workers / average_retry_latency
```

默认 16 个重试槽位、平均 15 ms 时约为 1000 次/秒。若重试队列持续增长，
应增加预留槽位或降低首轮负载，而不是取消预算上限。

## 生命周期

- `WaitIdle(ctx)`：等待所有已接收任务及其补偿到达终态，适合测试和排空；
- `Shutdown(ctx)`：停止接收新任务，排空已接收任务，再停止 worker；
- `Close()`：立即停止并取消运行中的 attempt，不保证任务落盘或计数完整。

`Task.Run` 应尊重传入的 `context.Context`；执行器通过 context 超时取消
外部调用，而不会强制杀死 goroutine。

## 代码结构

```text
internal/executor/
  config.go        配置与校验
  reservation.go   首轮/重试槽位预留不变量
  budget.go        有界重试令牌桶
  backoff.go       20 秒上限的等抖动退避
  delay_queue.go   有界延迟最小堆
  metrics.go       固定桶 p99 与计数器
  executor.go      调度、worker、生命周期
cmd/executor-sim/  并发负载与 SLO 判定工具
```
