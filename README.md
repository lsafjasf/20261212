# WAL 校验块：局部隔离、局部替换与版本共存

本项目用纯 Go 标准库实现一个可损坏隔离的 WAL 校验块格式和验收程序。单个块的
CRC、长度或魔数损坏只会被定位并跳过，后续健康块仍可顺序回放；旧格式 V1 与新
格式 V2 可以在同一个日志文件中共存，损坏块还能按原偏移做等长局部替换。

## 验收结果

`make accept` 会运行 32768 个事务、每个事务 2048 字节载荷（有效日志
64 MiB），并生成 `artifacts/acceptance.json`。最近一次正式运行的关键结果：

- 健康事务恢复率：`1.0`，32767 个未损坏事务全部恢复。
- 错误块定位率：`1.0`，注入的 1 个损坏块精确报告到偏移 `0`、块序号 `0`。
- 恢复耗时：多次运行约 `0.04–0.07s`，远低于 `20s` 上限。
- 额外空间：`2.05078125%`，低于 `8%` 上限。
- 吞吐比例：最终 A/B 口径下多次运行均大于 `1.1`，最近一次脚本运行为约 `1.93`；
  验收门限为 `ratio >= 0.8`（允许最多 20% 下降）。
- 损坏扫描后的格式计数为 `7` 个健康 V1、`32760` 个 V2；逻辑记录版本同样共存。
- 局部替换后重新扫描可恢复全部 `32768` 个事务，文件长度和相邻块字节不变。

指标会随共享机器负载和页缓存状态波动；`artifacts/acceptance.json` 保存最近一次
完整运行的原始数值和逐项布尔检查。

## 块格式

每个 WAL 块由固定头、载荷和 CRC 尾组成，固定元数据开销为 42 字节：

```text
magic[8] = "WALBLOCK"
format_version u8        # 1 = 兼容 V1，2 = 当前 V2
record_version u8         # 逻辑事务 schema 版本，1/2
flags u8                 # bit0 = committed
reserved u8
epoch u16 LE
lsn u64 LE
batch_id u64 LE
sequence u32 LE
data_length u32 LE       # 固定头共 38 字节
payload[data_length]
crc32_ieee u32 LE        # 覆盖固定头和载荷，共 4 字节
```

默认载荷为 2048 字节时，每块额外开销为 `42 / 2048 = 2.05078125%`；即使载荷
只有 1024 字节，开销也只有 `4.1015625%`，仍低于 8% 预算。

V1 和 V2 使用相同的 38 字节头边界和 CRC-32/IEEE 校验，但通过
`format_version` 区分格式世代；`record_version` 单独表达事务载荷 schema。扫描器
按版本解释块，因此迁移期间无需重写整个日志即可让新旧块共存。

## 损坏隔离与定位

扫描器按块边界顺序前进：

1. 读取 38 字节固定头并检查 `WALBLOCK` 魔数、版本和长度上限。
2. 根据 `data_length` 计算完整块跨度，读取载荷和尾部 CRC。
3. CRC、魔数或长度失败时，生成 `wal.Corruption`，包含：
   `Offset`、`Span`、`Index`、`LSN`、`FormatVersion`、`RecordVersion`、
   `Reason`、期望/实际校验值。
4. 对 CRC 不匹配但头仍完整的块，扫描器按声明跨度跳过；对魔数损坏的头，会尝试
   重新同步到下一个 `WALBLOCK`。
5. 所有健康块继续进入恢复结果，因此单块损坏不会让整个日志不可用。

验收场景在第 0 个 V1 块的载荷首字节注入翻转。该块位于文件偏移 0，扫描结果精确
报告同一偏移和块序号；其余 32767 个健康事务全部恢复。末尾整帧被清零、
`ReaderAt` 与字节切片扫描一致性等边界由单元测试覆盖。

## 局部替换

`wal.Log.ReplaceFrameAt` 在原偏移执行 `WriteAt` 和 `Sync`，不移动后续块、不改
文件长度。替换帧必须与旧块编码跨度相同；固定载荷验收中可用 V2 新块替换损坏的
V1 块，同时保留相同 LSN、BatchID、Sequence 和载荷。替换后：

- 原损坏坐标变为有效 V2 块；
- 剩余 7 个 V1 块和其他 V2 块继续可读；
- 相邻块前缀/后缀字节与原文件一致；
- 全量恢复得到 32768 个事务。

若新记录长度不同，应使用日志压缩/重建路径；等长块的原地修复正是本项目实现的
局部替换语义。

## 编程接口

```go
import "walcheck/wal"

log, err := wal.Create("/var/lib/wal/wal.log")
if err != nil {
    return err
}
payload := []byte("transaction payload")
_, err = log.AppendFrame(wal.Header{
    FormatVersion: wal.FormatV2,
    RecordVersion: wal.RecordV2,
    Flags:         wal.FlagCommitted,
    Epoch:         1,
    LSN:           1,
    BatchID:       1,
    Sequence:      0,
    DataLength:    uint32(len(payload)),
}, payload)

recovery, err := wal.RecoverFile("/var/lib/wal/wal.log")
for _, tx := range recovery.Transactions {
    // tx.Payload  aliases the scanned file image; apply it in LSN/physical order.
    _ = tx
}
for _, bad := range recovery.Corruptions {
    // bad.Offset / bad.Index is the precise repair or alert coordinate.
    _ = bad
}

err = wal.ReplaceFrameFile(
    "/var/lib/wal/wal.log",
    recovery.Corruptions[0].Offset,
    replacementHeader,
    replacementPayload,
)
```

也可以直接使用 `wal.ScanBytes`、`wal.ScanFile` 或 `wal.ScanReaderAt`，便于接入
mmap、对象存储分块读取或自定义回放器。

## 运行与验证

```bash
make fmt        # gofmt
make test       # go test ./... -count=1
make race       # race-enabled tests
make vet        # go vet ./...
make accept     # 生成 artifacts/acceptance.json
make bench      # WAL 扫描/回放基准
```

单独调整验收规模：

```bash
go run ./cmd/walcheck \
  -transactions 32768 \
  -payload 2048 \
  -v1-every 4096 \
  -rounds 7 \
  -json artifacts/acceptance.json
```

CLI 退出码为 `0` 表示所有验收门限通过，`2` 表示报告已生成但有门限失败，`1`
表示执行错误。

## 代码结构

- `wal/format.go`：常量、38 字节头、CRC-32/IEEE 和帧编解码。
- `wal/scan.go`：字节/文件/ReaderAt 扫描、损坏坐标与版本计数。
- `wal/recovery.go`：事务恢复、顺序回放和内存 Store。
- `wal/log.go`：追加、按偏移局部替换和持久化。
- `wal/wal_test.go`：往返、隔离、尾部损坏、扫描一致性、替换测试。
- `wal/bench_test.go`：扫描、恢复和 CRC 基准。
- `cmd/walcheck/acceptance.go`：确定性验收场景和门限判定。
- `cmd/walcheck/report.go`：报告结构、载荷生成和 A/B 基准。
- `cmd/walcheck/main.go`：命令行参数与 JSON 输出。

本实现只依赖 Go 标准库，`go.mod` 声明 `go 1.24`，在 Go 1.27 工具链下验证通过。
