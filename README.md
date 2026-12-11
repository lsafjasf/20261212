# LSM 在线外部有序数据段摄入

本仓库用纯 Go 标准库实现了一个可运行的 LSM 摄取引擎：外部有序数据流可在数据库持续点写和后台压缩时单遍构建为不可变有序段，并通过全局序列号、原子清单和原子版本指针在线发布。读路径对 MemTable 与所有段做序列号仲裁，保证同一个键在任一时刻只暴露最新可见版本。

完整设计见 [`DESIGN.md`](DESIGN.md)，机器可读基准见 [`artifacts/bench.json`](artifacts/bench.json)、[`artifacts/bench-1m.json`](artifacts/bench-1m.json)、[`artifacts/bench-10m.json`](artifacts/bench-10m.json) 和真实十亿键产物 [`artifacts/bench-1b.json`](artifacts/bench-1b.json)。

## 验收对照

| 需求 | 本实现的保证 | 最近验证 |
| --- | --- | --- |
| 批量导入与点写、压缩交错 | 导入构建不持写/版本锁；发布只做一次清单提交和原子指针切换；压缩构建期间导入仍可新增段 | `TestIngestInterleavesWithPointWritesBySequence`、`TestConcurrentWritersIngestScanAndCompaction` |
| 每键只有一个最新可见版本 | 全局单调 `Seq`；`Get`/`ScanLatest` 合并 MemTable 与 Segment，同键取最大序列号，tombstone 屏蔽旧值 | 1100 万键基准扫描 `observed=11000000 mismatches=0` |
| 重复摄取为零 | 持久化 `IngestID` 幂等记录；重试返回原段，不追加可见副本；重开后仍生效 | `TestIngestIdempotentCompactionAndReopen` |
| 旧值回退为零 | 压缩保留最新记录/墓碑，清单原子替换，WAL 与段 CRC 校验，崩溃后清理孤儿段并重放 WAL | 交错后压缩、重复压缩、重开和 WAL 恢复测试全部通过 |
| 十亿键 40 分钟 | 顺序段写入、稀疏索引、CRC 和流式编码；真实 10 亿键 ext4 运行耗时 `939.45 s`（`15.66 min`），速率 `1,064,451 keys/s` | [`artifacts/bench-1b.json`](artifacts/bench-1b.json) |
| 写 p99 ≤ 150 ms | 点写只做序号分配、WAL 顺序追加和并发 map 更新；8 writer 基准与测试双重采样 | 最终默认回归 p99 `0.534 ms`；百万写 p99 `0.471 ms`；十亿运行 p99 `0.406 ms`；单元门限 150 ms |
| 导入期间压缩吞吐下降 ≤ 25% | 同一压缩负载做无导入/并发导入对照，要求吞吐比 `>=0.75` | 最终默认对照 ratio `0.972`（下降 `2.79%`）；百万级 ratio `0.954`；十亿运行 ratio `1.025` |
| 临时空间 ≤ 导入量 12% | 有序输入无需外排；段只写一次；采样器统计未跟踪 `.tmp`/孤儿段/过期文件 | 多次基准 `peak_extra_bytes=0`，`extra_ratio=0%` |

上表中的本机环境为 Ubuntu/WSL2、Linux amd64、Go 1.27.4；默认基准数据库位于 tmpfs 且开启 WAL fsync，百万/千万/十亿规模使用工作区 ext4 目录并关闭逐写 WAL fsync 以测量导入与段路径。十亿键运行还包含 10 万并发点写、百万键压缩对照和全量键值扫描。

## 快速验证

```sh
# 单元测试 + race + vet
go test ./... -count=1
go test -race ./lsm -count=1
go vet ./...

# 一键脚本（格式化、测试、race、vet、默认基准）
./scripts/verify.sh

# 构建基准命令
make build

# 默认规模：200k 导入 + 200k 点写 + 200k 压缩对照
./bin/lsmbench -json artifacts/bench.json
```

常用基准参数：

```sh
./bin/lsmbench \
  -keys=1000000 \
  -point-writes=1000000 \
  -writers=8 \
  -compact-keys=1000000 \
  -compact-chunks=16 \
  -contention-keys=1000000 \
  -value-bytes=64 \
  -json artifacts/bench-1m.json
```

大规模运行建议显式指定大盘目录，避免默认 `/tmp` tmpfs 容量不足：

```sh
./bin/lsmbench -dir artifacts/bench-root -sync-wal=false \
  -keys=10000000 -point-writes=500000 -writers=8 \
  -compact-keys=2000000 -compact-chunks=32 \
  -contention-keys=1000000 -value-bytes=64 \
  -json artifacts/bench-10m.json
```

## 库用法

```go
package main

import (
    "context"
    "fmt"
    "io"
    "lsmingest/lsm"
)

type source struct{ records []lsm.Record; pos int }

func (s *source) Next() (lsm.Record, error) {
    if s.pos >= len(s.records) {
        return lsm.Record{}, io.EOF
    }
    r := s.records[s.pos]
    s.pos++
    return r, nil
}
func (s *source) Close() error { return nil }

func main() {
    db, err := lsm.Open(lsm.DefaultConfig("/var/lib/lsm-ingest"))
    if err != nil { panic(err) }
    defer db.Close()

    _ = db.Put([]byte("user:1"), []byte("point-write"))

    records := []lsm.Record{
        {Key: []byte("user:1"), Value: []byte("ordered-import")},
        {Key: []byte("user:2"), Value: []byte("ordered-import")},
    }
    result, err := db.IngestOrderedSource(
        context.Background(),
        &source{records: records},
        lsm.IngestOptions{ID: "batch-20261212-0074"},
    )
    if err != nil { panic(err) }
    fmt.Printf("published segment=%d keys=%d seq=%d reused=%v\n",
        result.SegmentID, result.Keys, result.Seq, result.Reused)

    value, ok, err := db.Get([]byte("user:1"))
    if err != nil { panic(err) }
    fmt.Printf("latest=%q ok=%v\n", value, ok)

    if _, err := db.CompactAll(); err != nil { panic(err) }
}
```

同一 `ID` 的重试会返回 `Reused=true` 和原段元数据；更换 `ID` 的重新导入会作为更新批次获得更大序列号，读路径仍只返回最新值。

## 目录结构

- `lsm/types.go`：记录、配置、导入选项和指标类型。
- `lsm/codec.go`：varint、记录帧和索引编码。
- `lsm/segment.go`：有序段写入器、元数据、SHA-256 和 footer。
- `lsm/segment_reader.go`：CRC 校验、稀疏索引点查和顺序迭代。
- `lsm/memtable.go`：并发安全的最新版本内存表。
- `lsm/wal.go`：WAL 帧追加、CRC、撕裂尾恢复和目录 fsync。
- `lsm/manifest.go`：`MANIFEST.json` 原子快照和导入幂等表。
- `lsm/version.go`：不可变版本与段集合替换。
- `lsm/merge.go`：键升序、同键序列号降序的 k-way 合并。
- `lsm/db.go`：打开/恢复、点写、点查、扫描、reader 缓存和生命周期。
- `lsm/flush.go`：MemTable 轮转、刷段和后台循环。
- `lsm/ingest.go`：在线有序源导入、幂等提交和暂存清理。
- `lsm/compaction.go`：全量合并压缩、原子替换和旧文件 GC。
- `lsm/space.go`：live/staging/extra/WAL/manifest 空间分类。
- `cmd/lsmbench/`：吞吐、p99、压缩对照、空间采样、全量校验和 JSON 报告。
- `lsm/*_test.go`：格式、语义、恢复、并发 race、SLO 和空间测试。
- `scripts/verify.sh`、`Makefile`：统一验证入口。

## 测试与证据

当前本地验证结果：

```text
go test ./... -count=1                 ok  lsmingest/lsm
go test -race ./lsm -count=1          ok  lsmingest/lsm
go vet ./...                          clean
```

基准 JSON 中包含完整机器可读字段：导入键数/逻辑字节/段字节/速率/十亿外推分钟、写延迟分位、压缩 baseline/contended 速率与比值、空间峰值和全量键值校验。`cmd/lsmbench` 退出码为 0 当且仅当所有 SLO 与校验通过；否则输出 `RESULT: FAIL` 并返回非零状态。

真实十亿键运行（[`artifacts/bench-1b.json`](artifacts/bench-1b.json)，64 B 值、键形如 `ingest-%012d`）：

- 导入：`1,000,000,000` keys，逻辑载荷 `83.0 GB`，段文件 `95.8 GB`，耗时 `939.45 s` = `15.66 min`，门限 `40 min`；
- 正确性：`ScanLatest` 观测 `1,000,100,000` 个唯一活键（十亿导入 + 十万点写），值不匹配 `0`；
- 点写 p99：`0.406 ms`，最大 `2.427 ms`，门限 `150 ms`；
- 压缩对照：百万键 baseline `885,913 keys/s`，并发导入下 `907,679 keys/s`，比值 `1.0246`，下降 `0%`；
- 临时额外空间峰值：`0 B`，`extra_ratio=0%`，门限 `12%`；被跟踪的发布中段本身为 `95.8 GB`，是导入数据的一次落盘而非额外 scratch。

## 设计说明

[`DESIGN.md`](DESIGN.md) 详细描述了序列号线性化、段格式、崩溃恢复、原子发布、压缩仲裁、幂等语义、空间计量、压缩 QoS 和生产化边界。该实现不依赖第三方库，适合作为该需求的可执行参考实现和回归测试基线。
