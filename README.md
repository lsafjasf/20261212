# TierGuard

面向冷热分层文件的读取校验与后台巡检实现。前台读路径保证每个实际从磁盘读出的数据块都先完成 SHA-256 校验；冷文件的后台巡检覆盖率可在运行时调整，并由一个 Guard 级的共享 I/O 令牌桶统一限流。大批量查询只能争用这份预算，不能各自放大后台流量。

## 验收对应关系

| 要求 | 实现与证据 |
| --- | --- |
| 读到的坏块漏检为零 | `ReadAt` 在拷贝前校验每个缓存未命中块；校验失败返回 `ErrCorruptBlock`，该块字节不会写入调用方缓冲区。基准对热、冷各注入一个坏块，`detected=2 / missed=0 / leaked=0`。 |
| 热文件校验延迟中位数不超过 20 ms | 前台读不进入后台队列、不等待 I/O 预算；使用 16 分片有界块缓存。4096 次随机热读 p50 为 `0.058 ms`，8 MiB 热文件整文件校验 p50 为 `2.900 ms`。 |
| 冷文件后台校验吞吐至少为基线 70% | 基线与目标使用同样的 8 个校验 worker 和 SHA-256 路径；目标扫描共享预算。实测吞吐比为 `1.0249`。 |
| 校验流量可降 35% | 默认冷覆盖率为 `0.65`；按整批块数取 `floor(total * coverage)` 后分配，避免逐文件四舍五入抬高覆盖率。实测下降 `35.03%`。 |
| 额外内存不超过 160 MB | 默认 `MemoryLimit=160 MiB`，块缓存 48 MiB，目录元数据在注册时按剩余额度硬限制。实测额外堆内存 `93.97 MiB`。 |
| 大批量查询共享后台 I/O 预算 | 所有 `Scrub` 调用共用同一个 `budget` 令牌桶；扫描任务在读取前按字节预留。低速率并发测试确认四个查询的总耗时受同一预算约束。 |

这里将“覆盖率”定义为后台主动巡检的文件块比例。前台实际读取必须保持 100% 校验，否则无法同时满足“可调覆盖率”和“坏块零漏检”。覆盖率只减少主动巡检流量，不降低被读取数据的保证。

## 架构

- `internal/catalog`：`.tvg` 侧车索引，每块 32 字节 SHA-256；侧车自身带校验和并原子替换。
- `internal/guard/read.go`：后备块对齐读取、校验、仅在校验成功后拷贝；损坏块不进入缓存。
- `internal/guard/cache.go`：16 分片 LRU，缓存大小计入硬预算。
- `internal/guard/budget.go`：连续补充的共享令牌桶，所有批量巡检共用。
- `internal/guard/scrub.go`：覆盖率快照、批量取整采样、轮转起点、范围分片、worker 池和损坏块汇总。
- `internal/guard/baseline.go`：同校验路径、无预算的顺序吞吐基线。
- `internal/bench`：热冷数据集生成、坏块探针、延迟/吞吐/流量/内存测量。
- `cmd/tierguard`：基准、建索引和全量校验命令。

数据文件格式不变；`tierguard index FILE` 生成 `FILE.tvg`。数据文件按索引建立时的内容视为不可变，同尺寸原地改写会由块校验发现。

## 使用

```bash
make build

# 为数据文件建立块索引
./bin/tierguard index -block-size 131072 /data/cold.dat

# 全量校验；有坏块时返回非零
./bin/tierguard verify -block-size 131072 /data/cold.dat

# 运行默认基准，并把机器可读结果写到 artifacts/bench.json
./bin/tierguard bench -json artifacts/bench.json
```

默认基准使用 48 个 8 MiB 热文件、24 个 16 MiB 冷文件、128 KiB 块、8 个后台 worker 和 4096 次热读采样。`-coverage`、`-memory-mib`、`-cache-mib`、`-budget-mib`、`-workers` 均可调整。

库用法：

```go
cfg := guard.DefaultConfig()
cfg.BlockSize = 128 << 10
cfg.ColdCoverage = 0.65
store, _ := guard.New(cfg)
defer store.Close()

cold, _ := store.Register("/data/cold.dat", guard.Cold)
_ = store.SetCoverage(guard.Cold, 0.65) // 运行时可调，下一批巡检生效

var dst [4096]byte
_, err := store.ReadAt(ctx, cold, dst[:], offset) // 前台始终逐块校验
result, _ := store.ScrubTier(ctx, guard.Cold, seed)
```

`Scrub`/`ScrubTier` 在启动时快照覆盖率。提交更多查询只会增加任务，不会创建新的预算桶。热读路径不获取后台预算，因此冷巡检排队不会把延迟转移到热文件。

## 验证

```bash
make test
make race
make vet
make smoke
```

测试覆盖：即使冷覆盖率为 0，腐坏块仍被检出且不泄漏；侧车篡改、尺寸变化和元数据预算拒绝；批量覆盖率取下限；运行时覆盖率更新；多个并发查询共享预算；冷扫描报告损坏块。

最近一次 `make smoke` 的代表性结果：

| 指标 | 实测 | 门限 |
| --- | ---: | ---: |
| 坏块探针 | `2/2` 检出，`0` 漏检，`0` 泄漏 | 零漏检 |
| 热读 p50 | `0.058 ms` | `<= 20 ms` |
| 热读 p95 / p99 | `0.112 / 0.180 ms` | 参考 |
| 热文件整文件校验 p50 | `2.900 ms` | `<= 20 ms` |
| 冷后台吞吐比 | `1.0249` | `>= 0.70` |
| 覆盖率 0.65 时流量下降 | `35.03%` | `>= 35%` |
| 额外堆内存 | `93.97 MiB` | `<= 160 MiB` |
| 块缓存常驻 / 元数据 | `46.02 MiB / 0.19 MiB` | 计入内存上限 |

本机为 Linux/WSL2、20 逻辑核、Go 1.27.4。文件位于 tmpfs，基准预算设为 32 GiB/s 以避免把故意限速误算成校验吞吐开销；共享预算的真实限流由 `TestConcurrentBulkQueriesShareBudget` 在 8 MiB/s 下独立验证。原始输出见 `artifacts/bench.json` 和 `artifacts/bench.txt`。
