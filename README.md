# SnapshotReclaim

面向长期快照退出的分阶段空间归还实现。快照、活动键和在线点读共享同一套
内容寻址块存储；快照退休只改变可见性，后台回收器在多轮批次中递减块引用，
只有活动数据、其他快照和观察者都不再引用某块时才删除文件。

## 需求对应

| 要求 | 实现 | 验证 |
| --- | --- | --- |
| 分阶段归还存储 | `active -> retired -> planned -> released` 状态机；退休只落目录记录，回收器按批递减引用并删除 | `internal/snapstore/reclaim.go`、`reclaim_release.go` |
| 清理只释放无观察者空间 | 每次 `Acquire` 生成独立观察者句柄并增加规范快照 pin；回收器等待 pin 归零，块级读也额外 pin 块 | `snapshot.go`、`TestObserverDefersReclaim`、`TestObserversAreIndependent` |
| 超期快照不复活 | 快照过期后写 `retire` 记录；`Open` 重放日志时先把已过期快照降级为 retired，再允许服务 | `TestExpiredSnapshotDoesNotResurrect` |
| 在用数据不消失 | 活动键和活动快照计入块引用；历史 `put` 记录不再要求旧块仍存在，最终活动引用缺块则拒绝启动 | `TestSharedBlockSurvivesSnapshotRetire`、`TestRecoveryIgnoresReclaimedHistoricalPuts` |
| 1000 次退出归还率 >= 95% | 唯一块实例名 + CRC 目录日志 + 引用归零后才删除；回收计划按唯一候选块统计 | 本次实测 `1.0000` |
| 清理 <= 6 分钟 | 默认批大小 32、批间隔 5 ms，回收上下文有 6 分钟硬截止 | 本次实测 `0.707 s` |
| 清理期读 p95 <= 140 ms | 点读只持短读锁并 pin 块；回收元数据摘除在锁内，文件 unlink 在锁外 | 本次实测 `0.008 ms` |
| 后台吞吐降幅 <= 35% | 回收按批让出执行权；基线和清理期使用相同 4 个前台读线程 | 本次实测比值 `1.000` |

## 快速开始

```bash
go test ./...
go test -race ./...
go vet ./...

# 完整 1000 快照验收，写入 JSON 报告
go run ./cmd/snapreclaim -json artifacts/verification.json

# 一键格式、静态检查、测试、竞态和验收
make verify
```

验收命令默认使用 32 个稳定活动键、每个 4096 字节；每个快照带 4 个只属于
自己的版本块，然后连续创建、退休 1000 个快照。初始块文件为 4032 个，回收后
留下 32 个活动块；4 个点读线程和后台吞吐线程与清理重叠执行。

## 实测结果

本机 Linux、Go 1.27.4、20 逻辑核的一次完整运行：

| 指标 | 门禁 | 实测 |
| --- | ---: | ---: |
| 快照数 / 唯一候选块 | 1000 / 4000 | 1000 / 4000 |
| 初始块字节 | - | 16,515,072 |
| 回收后块字节 | - | 131,072 |
| 空间归还率 | >= 95% | 100% |
| 清理耗时 | <= 360 s | 0.707 s |
| 清理期读 p95 | <= 140 ms | 0.008 ms |
| 清理期读错误 | 0 | 0 |
| 退休快照新读取 | 0 | 0 |
| 既有观察者读错误 | 0 | 0 |
| 过期快照复活 | 0 | 0 |
| 在用数据消失 | 0 | 0 |
| 后台吞吐比 | >= 0.65 | 1.000 |
| 重启剩余候选 | 0 | 0 |

机器共享负载和文件系统缓存会影响绝对值，但所有门禁都有明显余量。JSON 报告
包含 `checks`、分位数、吞吐、空间明细、回收器累计量和关闭前存储统计。

## 核心设计

- **不可变块**：块以 SHA-256 内容 ID 索引，文件名带唯一实例后缀。旧实例正在
  锁外删除时，同内容重新写入也不会竞争同一路径。
- **目录日志**：`catalog.log` 使用 `长度 + CRC32 + JSON` 帧；`put/del`、
  `snap/retire` 同步落盘。尾部半条记录在恢复时截断，中间 CRC 错误拒绝启动。
- **观察者**：快照退休后新 `Acquire` 失败；退休前已取得的句柄仍可读，直到
  `Close`。回收器对每个快照等待 pin 归零，不会误删仍被读的块。
- **引用计数**：活动键、活动快照、退休但未完成回收的快照都持有块引用。只有
  引用为 0 且块读 pin 为 0 时，元数据才在写锁内摘除，文件随后在锁外删除。
- **回收提交**：`reclaimed` 记录不需要同步刷盘，因为丢失它只会让重启后安全
  重试；`snap` 和 `retire` 记录必须同步，避免退休状态回退。
- **启动对账**：重放后校验所有活动键和活动快照引用的块存在；历史已删除键的
  旧块允许已被回收，不会阻塞启动。

完整状态机、崩溃窗口和复杂度分析见 `docs/DESIGN.md`。

## 目录

```text
cmd/snapreclaim/       验收与基准命令
internal/snapstore/    块存储、快照、观察者、目录日志、回收器
internal/bench/        1000 快照场景与 9 项门禁
docs/DESIGN.md         设计与崩溃恢复说明
artifacts/             历史参考报告与本地验证报告
```

## API 示例

```go
cfg := snapstore.DefaultConfig("/var/lib/snapshot-reclaim")
store, err := snapstore.Open(cfg)
if err != nil {
    return err
}
defer store.Close()

if err := store.Put("key", []byte("value")); err != nil {
    return err
}
if _, err := store.CreateSnapshot("snap-1", 0); err != nil {
    return err
}
view, err := store.Acquire("snap-1")
if err != nil {
    return err
}
defer view.Close()

if err := store.Retire("snap-1", "manual"); err != nil {
    return err
}
// 既有 view 仍可读；Close 后其独占块才可被回收。
stats, err := store.ReclaimAll(context.Background(), snapstore.ReclaimOptions{})
_ = stats
```

默认 `Open` 会启动过期扫描和后台回收协程；验收场景通过
`DisableAutoReclaim` 固定时序，再显式调用 `ReclaimAll`。

## 边界

- 这是单进程块存储原型；同一目录由多个写进程共享时需要外部 leader 或分布式锁。
- 目录日志当前不做在线压缩；本任务规模（数千条记录）下重放为毫秒级。长期运行
  可增加分段日志与检查点。
- 块文件按内容去重；回收统计按“本次计划中的唯一可回收块”计算，不把活动键
  正在使用的共享块计入候选字节。
