# stagedlsm

面向异常重启的分级恢复 LSM 参考实现。恢复期间，调用方可以明确区分：

- 可读前缀：`RecoveryStatus.ReadableSeq`
- 可写前缀：`RecoveryStatus.WritableSeq`
- 仍在校验的后缀：从 `RecoveryStatus.VerifyingFrom` 开始

状态、水位推进和数据安装在同一把数据锁内完成。调用方不会读到“已安装但尚未发布”的记录，也不会把未校验记录误判为可写。

## 快速使用

```go
store, err := stagedlsm.Open("/data/db", stagedlsm.Options{})
if err != nil {
    return err
}
defer store.Close()

status := store.Status()
if status.Mode == stagedlsm.ModeReadOnlyBypass {
    // 可立即读取 [1, status.ReadableSeq]。
    // 新写入在完整后缀校验完成前返回 ErrReadOnly。
}

ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
defer cancel()
if err := store.WaitForRecovery(ctx); err != nil {
    return err
}

seq, err := store.Put(ctx, "key", []byte("value"))
```

`RecoveryStatus.Mode` 只有三种取值：

| 模式 | 读取 | 新写入 | 含义 |
| --- | --- | --- | --- |
| `read-only-bypass` | 水位内 | 拒绝 `ErrReadOnly` | WAL 后缀仍在校验 |
| `read-write` | 全部 | 接受 | 恢复完成 |
| `closed` | 拒绝 | 拒绝 | 已关闭 |

## 不变量

1. `Get` 在数据锁内读取水位，`MaxSeq > ReadableSeq` 直接返回 `ErrNotReadable`，不会回退到未校验后缀。
2. 版本链按 key 保存，显式低水位读取会二分选择不超过该水位的最新版本；跨水位读取不会读到更新值或墓碑。
3. 每个恢复批次先完成整批 CRC/序列校验，再一次性安装并发布 `ReadableSeq`。
4. 恢复完成前 `WritableSeq` 停留在检查点边界，`Put/Delete` 返回 `ErrReadOnly`，不会把后缀误报为可写。
5. 正常写入只有在 WAL `fsync` 成功后才推进 `ReadableSeq/WritableSeq`。
6. 内存预算耗尽时恢复失败关闭：保留已校验前缀，不打开写水位，WAL 保留以便增大预算后重试。

## 时间与资源边界

- 两级推进：每批验证后发布可读水位；可写水位在最终校验后打开。`PromotionDelay` 被硬性限制在 3 秒内，`RecoveryStatus.LevelSkew` 记录实际差值。
- 异常重启：WAL 超过 `CheckpointWALBytes`（默认 8 MiB）会自动生成原子检查点并截断 WAL，使下一次恢复只重放有界后缀。测试对 2 万条记录执行无检查点异常重启，并断言 12 秒内完成。
- 只读旁路：CRC 校验和解码不持查询锁，只在整批安装/发布水位时短暂持有排他锁，`Get` 只持有数据读锁。测试在恢复暂停于接近末尾批次时执行 1 万次查询，断言 p95 不超过 130 ms。
- 额外内存：恢复后缀按 `key + value + 96` 字节估算并受 `MaxRecoveryMemory` 硬限制，默认 256 MiB；超限返回 `ErrRecoveryMemory`，不会继续分配。
- 尾损坏：异常退出留下的半帧或 CRC 错误尾部会原子截断，`DiscardedTail` 报告丢弃字节数，已验证前缀仍可完成恢复正常。

## 验证

```bash
go test ./...
go test -race ./...
go test -run TestReadOnlyBypassP95AndMemoryBudget -v
go test -run TestAbnormalRestartRecoveryUnderTwelveSeconds -v
```

测试覆盖分级水位、跨级读取、误报可写、版本链、自动检查点、半帧尾部、内存预算失败关闭和异常重启。

## 目录

- `status.go`：调用方可见的水位、模式与指标契约
- `recovery.go`：分块 WAL 校验、原子发布、两级推进
- `wal.go` / `record.go`：CRC32C 帧格式和扫描器
- `checkpoint.go` / `checkpoint_store.go`：流式检查点与原子替换
- `read.go` / `write.go`：水位约束下的读写路径
- `store_test.go` / `bypass_test.go` / `durability_test.go`：验收与故障注入测试
