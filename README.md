# LSM 超时写入提交确认

这是一个无第三方依赖的 Go LSM 存储，实现了超时写入的提交结果确认模式。调用方在
超时后可以用同一 `request_id` 查询三种结果，而不需要猜测是否应重试：

| 状态 | 含义 | 调用方动作 |
| --- | --- | --- |
| `not_committed` | 没有已知的持久记录，且已接受的操作不会再提交 | 可安全地以同一请求重试 |
| `pending_recovery` | 请求已被接受，但当前进程无法证明持久化或应用已完成 | 不得重放副作用；重试同一 ID 只会汇合 |
| `persisted` | WAL 已持久化且更新已应用 | 可安全地返回成功；再写同一 ID 是幂等命中 |

写入确认只在 WAL `fsync` 成功且 MemTable 应用后返回。上下文超时只停止调用方等待，
不会取消已经进入提交队列的操作。这样不存在“调用方超时后后台已提交、调用方却重放”
的重复副作用窗口。

## 快速使用

```go
db, err := lsm.Open(lsm.DefaultConfig("/var/lib/lsm"))
if err != nil {
    panic(err)
}
defer db.Close()

ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
res, err := db.PutWithID(ctx, "order-42", []byte("account:7"), []byte("paid"))
cancel()
if err != nil && errors.Is(err, lsm.ErrCommitUnknown) {
    // Never reapply the side effect blindly. Resolve the same request ID.
    confirmation, confirmErr := db.Confirm(context.Background(), "order-42")
    fmt.Printf("state=%s err=%v\n", confirmation.State, confirmErr)
}

// A retry with the same ID joins the original commit and returns Duplicate=true.
res, err = db.PutWithID(context.Background(), "order-42",
    []byte("account:7"), []byte("paid"))
```

`Confirm` 默认最多等待 8 秒。`Status`/`ConfirmStatus` 是不等待的即时查询。

## 实现要点

- 每组 WAL 记录使用长度、CRC32C 和严格帧边界；恢复只接受完整有效前缀，撕裂尾会被
  截断且绝不产生虚假提交。
- 单写者队列把一批请求连续追加后执行一次 `fsync`；持久化成功后再应用 MemTable。
- 每个请求的 `request_id -> (fingerprint, seq, state)` 索引跨 MemTable、SST、压缩和
  重启保留；同 ID 不同内容返回 `ErrRequestIDConflict`。
- 活动 MemTable 达阈值时写为不可变 SST，随后才删除对应 WAL。压缩使用流式 k 路归并，
  不把全量数据一次性载入内存。
- 写路径在分配前预留逻辑内存；超过预算的请求以 `not_committed` 失败，不会产生虚假成功。

完整协议与崩溃矩阵见 [`DESIGN.md`](DESIGN.md)。

## 验证

```sh
make test
make race
make vet
make demo
make verify
```

直接运行演示/验收：

```sh
go run ./cmd/lsmdemo -mode bench -dir ./tmp/bench-final
```

`-mode verify` 在任一门槛失败时返回非零退出码。最近一次运行的摘要见
[`artifacts/verification.md`](artifacts/verification.md) 和
[`artifacts/verification.json`](artifacts/verification.json)。

关键自动化测试：

- `TestConfirmationThreeStates`：三态确认，以及 pending 期间重试只汇合不死循环。
- `TestFsyncFailureNeverReportsSuccess`：注入 fsync 失败，写入绝不返回 `persisted`。
- `TestTornWALTailDoesNotProduceFalseCommit`：撕裂帧只被恢复为 `not_committed`。
- `TestConcurrentSameRequestAppliesOnce`：并发相同 ID 只产生一次应用。
- `TestRetryDuringSlowCommitJoinsOneApplication`：慢提交期间的重试汇合到同一提交。
- `TestDuplicateSurvivesFlushAndCompaction`：请求索引跨刷盘、压缩和重开仍有效。
- `TestCrashRecoveryExactStateAndIdempotentRetry`：真实子进程异常退出后逐键校验。
- `TestWriteP99DuringConcurrentConfirmation`：确认负载下检查写 p99 和内存。
- `TestConfirmationAndRecoveryWithinEightSeconds`：恢复与确认的 8 秒上限。
- `TestMemoryBudget`：超预算请求安全失败，不误报成功。

## 目录

- `lsm/write.go`：请求幂等、组提交、内存预留和失败状态转换。
- `lsm/confirm.go`：三态查询与有界等待。
- `lsm/wal.go`：CRC 分帧 WAL、同步和撕裂尾恢复。
- `lsm/table.go`：不可变有序 SST、流式构建与迭代器。
- `lsm/recovery.go`：SST/WAL 重放、请求索引重建和恢复期刷盘。
- `lsm/compact.go`：流式 k 路归并压缩。
- `cmd/lsmdemo/`：并发基准、重开校验和机器可读报告。
