# WAL 分层存储在线换层

本仓库实现一个纯 Go 标准库的 WAL 段分层迁移引擎：已封存旧段可在 `hot` 与 `cold` 等层级间后台复制和原子换层，旧段始终可读；活动段的新写入不被迁移阻塞。

完整设计、崩溃窗口和指标映射见 [`docs/wal-online-tiering.md`](docs/wal-online-tiering.md)。

## 核心保证

- **零记录丢失**：全局连续序号、帧 CRC32、追加 fsync、原子清单、活动段撕裂尾修复、迁移后 SHA-256 双校验。
- **零重复段读取**：清单为每个段维护唯一权威 `Tier`；读路径只打开该层级，迁移提交是一次原子清单翻转。
- **切换 ≤ 10 s**：`SwitchWriteTier` 只封存当前段、写清单并创建新活动段，不搬运历史数据。
- **恢复 ≤ 15 s**：`Open` 对账中断迁移并修复活动尾；`Recover` 顺序校验全部帧和段摘要。
- **迁移 QoS**：共享字节令牌桶限速，可把后台迁移压到无限制基线的 50%；前台写入不经过迁移限速器。
- **在线交错验证**：8 个写入协程持续追加时运行迁移和换层，关闭重开后校验 12,000 条记录、序号、载荷集合和读取审计。

## 目录

- `internal/wal/record.go`：WAL 帧编码、CRC 和流式扫描。
- `internal/wal/tier.go`：`Tier` 抽象、本地目录实现、复制和摘要。
- `internal/wal/manifest.go`：原子 JSON 清单与段状态。
- `internal/wal/segment.go`：段写入器、尾帧修复和段扫描。
- `internal/wal/wal.go`：打开、恢复、迁移对账和目录快照。
- `internal/wal/append.go`：追加、轮转、在线换写层、关闭。
- `internal/wal/migration.go` / `migrate_segment.go`：后台迁移编排和单段状态机。
- `internal/wal/reader.go` / `recovery.go`：顺序读取、重复段审计和恢复校验。
- `cmd/wal-tier-demo`：可运行的端到端验收模拟器。
- `internal/wal/*_test.go`：单元、并发、竞态、故障注入、崩溃恢复和时限测试。

## 快速验证

```sh
go test ./...
go test -race -count=1 ./...
go run ./cmd/wal-tier-demo
```

典型模拟器输出（本机 Go 1.27.4 / Linux amd64）：

```text
records written    12000 (requested 12000, 8 writers)
switch cutover     ~0.06–1.0 ms (budget 10 s, pass=true)
switch route       hot -> cold epoch 1
recovery total     ~10 ms (budget 15 s, pass=true)
read audit         segments=27 catalog=27 duplicate=0 gaps=0 payload_mismatches=0 checksum_failures=0
final tier counts  cold=27
RESULT: PASS
```

低限速演示（把迁移限制到 1 MiB/s）：

```sh
go run ./cmd/wal-tier-demo -migration-rate-bps 1048576
go run ./cmd/wal-tier-demo -json
```

常用参数：`-records`、`-writers`、`-segment-bytes`、`-payload-bytes`、`-migration-rate-bps`、`-switch-timeout`、`-recovery-timeout`、`-dir`、`-json`。

## 库用法

```go
w, err := wal.OpenLocal("/var/lib/wal", 64<<20, true)
if err != nil {
    panic(err)
}
defer w.Close()

seq, err := w.Append([]byte("committed record"))
if err != nil {
    panic(err)
}
_ = seq

if _, err := w.SwitchWriteTier(wal.DefaultColdTier); err != nil {
    panic(err)
}
if _, err := w.MigrateAll(ctx, wal.DefaultColdTier, wal.MigrationOptions{
    RateBytesPerSecond: 8 << 20, // 按实测基线的 50% 配置
}); err != nil {
    panic(err)
}

records, audit, err := w.ReadAll()
if err != nil {
    panic(err)
}
if audit.DuplicateSegmentReads != 0 {
    panic("duplicate segment reads")
}
_ = records
```

自定义存储层实现 `wal.Tier` 后，可通过 `wal.Config{Tiers: ...}` 注册；接口只要求文件式打开、状态查询、重命名、删除和目录 fsync。
