# LSM 自适应范围过滤器

本仓库实现了一个可在线调整误判预算的 LSM 范围过滤器：每个不可变段先做闭区间键边界判断，再查询段内 Bloom；点查在区间门或 Bloom 阴性时立即排除不存在键，已存在键则通过同一套确定性哈希和不可变段数据保证零漏判。预算调整在后台重建段过滤器，并通过原子指针切换发布新状态，读路径不等待重建锁。

## 验收门槛与实测

最终执行 `./scripts/verify.sh`（包含 `gofmt`、`go vet`、普通测试、`go test -race` 和 200 万键基准）。本次基准参数为 `keys=2000000 segments=16 target=0.02 seed=82745 absent=300000 latency=200000 scan-rounds=30 concurrent-adjust=true`，机器为 Linux/WSL2、Go 1.27.4、20 逻辑核。

| 要求 | 门禁 | 本次实测 | 结论 |
| --- | ---: | ---: | --- |
| 已存在键漏判 | `0` | 2,000,000 个已存在键核对，`existing_misses=0`；200,000 次并发调预算期间点查 `existing_misses=0` | 通过 |
| 不存在键误判率 | `< 3%` | 300,000 个缺失探针，6,145 个 Bloom 假阳性，观察 FPR `2.0483%`；理论 FPR `2.0087%` | 通过 |
| 点查尾延迟 | `p999 <= 70 ms` | p50 `0.000997 ms`、p99 `0.002229 ms`、p999 `0.012969 ms`、max `0.430940 ms` | 通过 |
| 过滤内存 | `<= 192 MiB` | `2,039,808` 字节 = `1.9453 MiB`（含每段 256 字节头记账） | 通过 |
| 顺序扫描吞吐 | `ratio >= 0.80` | 基线 `151,321,171 keys/s`，过滤扫描 `153,571,523 keys/s`，比值 `1.0149` | 通过 |
| 在线调预算 | 并发读期间生效 | 延迟测量期间依次调整到 `0.025 -> 0.015 -> 0.022 -> 0.020`，Generation 从 1 到 5；最后一次重建 `54.24 ms` | 通过 |

机器共享负载会影响绝对扫描速度和最大延迟，但所有 SLO 均有数量级余量。机器可读报告写入 `artifacts/benchmark.json`，终端输出写入 `artifacts/benchmark-output.txt`；`scripts/check_benchmark.py` 会独立复查 JSON 门禁。

## 架构

- `internal/rangefilter/hash.go`：固定种子的 FNV 混合与双哈希生成器；同一键在构建和查询时产生完全相同的探针位置。
- `internal/rangefilter/bloom.go`：`[]uint64` 位数组、多探针置位/查询、Bloom 内存与理论 FPR 估算。
- `internal/rangefilter/budget.go`：目标 FPR 到位数和哈希探针数的规划；位数按 64 位字取整，探针数按 `m/n * ln 2` 取整并限制在 24 以内；192 MiB 上限会按段数和段头开销钳制几何。
- `internal/rangefilter/segment.go`：不可变、已排序的 `Entry` 段，保存 `MinKey/MaxKey`，并用 `atomic.Pointer[FilterState]` 发布当前 Bloom 与预算代际。
- `internal/rangefilter/range.go`：组合多个段的 `RangeFilter`，提供 `InRange`、`Lookup`、`ScanAll` 和 `ScanRange`。
- `internal/rangefilter/memtable.go` 与 `engine.go`：内存表写入/删除、排序 Flush、段追加、最新段优先的点查、tombstone 遮蔽、全量/范围扫描、指标和 `AdjustBudget` 在线重建。
- `internal/rangefilter/metrics.go`：基于原子计数器的查询、区间拒绝、Bloom 阴性、假阳性、调整次数和重建耗时快照。
- `cmd/rfbench/`：确定性工作负载、零漏判核对、缺失探针 FPR 统计、分位数延迟、同访问者口径的交替扫描对比、JSON 报告和可读摘要。
- `scripts/check_benchmark.py` 与 `scripts/verify.sh`：本地门禁检查和一键验证入口。

## 正确性与性能取舍

Bloom 只允许“可能存在”或“明确不存在”两种结论。构建时对每个已存在键执行与查询完全相同的哈希和置位路径，因此已存在键不会被 Bloom 判负；段边界使用构建后的最小/最大键做闭区间判断，也不会排除属于该段的键。点查在 Bloom 阳性后仍用排序键二分做精确核对，所以 Bloom 假阳性只会造成额外精确查找，不会返回错误值。

在线调整时，`AdjustBudget` 串行规划并重建各段新 Bloom，然后逐段原子替换 `FilterState`。正在执行的读路径会持有旧状态或加载新状态；旧段数据不可变，因此不需要全局读锁，也不会看到半构建 Bloom。`Get` 不获取重建互斥锁，重建只与其他预算调整串行。

扫描基准把同一批 `Entry` 分别交给扁平基线循环和 `Engine.ScanAll`，并使用同一个访问者累计长度/首字节校验和；30 轮中交替测量，避免把回调实现或代码生成差异算作过滤器开销。默认 200 万键仅使用约 1.95 MiB 过滤内存，远低于 192 MiB；`TestPlanParametersClampsHeavyWorkloadToMemoryLimit` 另外验证约 1.28 亿键/16 段、极低目标预算时几何会被钳制到上限内且理论 FPR 仍低于 3%。

## 使用

```sh
make test          # 15 个单元/契约测试
make race          # -race 并发测试
make vet           # go vet
make bench         # 构建 bin/rfbench 并生成 artifacts/benchmark.json
./scripts/verify.sh
```

自定义负载：

```sh
go run ./cmd/rfbench \
  -keys=2000000 -segments=16 -target=0.02 -seed=82745 \
  -absent=300000 -latency=200000 -scan-rounds=30 \
  -concurrent-adjust=true \
  -json-out=artifacts/benchmark.json
python3 scripts/check_benchmark.py artifacts/benchmark.json
```

库用法：

```go
engine, err := rangefilter.NewEngine(rangefilter.Config{
    TargetFPR:        0.02,
    MemoryLimitBytes: 192 << 20,
})
if err != nil {
    panic(err)
}

entries := []rangefilter.Entry{{Key: "0000000000000000", Value: []byte("value")}}
if _, err := engine.AddSegment(entries); err != nil {
    panic(err)
}

report, err := engine.AdjustBudget(0.015) // 下一次读立即使用新预算
if err != nil {
    panic(err)
}
_ = report

if entry, ok := engine.Get("0000000000000000"); ok {
    _ = entry
}

engine.ScanAll(func(entry rangefilter.Entry) bool {
    return true
})
```

测试覆盖 Bloom 零漏判与实际 FPR、几何公式和内存钳制、预算代际校验、200 万键等价契约、在线切换后零漏判、8 读 worker 与预算调整并发、Flush/tombstone、扫描顺序和指标计数。
