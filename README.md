# wal — 可在线切换记录布局的分段 WAL

`wal` 是一个 Go 实现的分段预写日志。它允许在持续写入期间把记录头从
V1 布局切换到 V2 布局，不需要停机、重写历史或复制全量日志；新进程重启
后按记录自身的魔数逐条解码，可以重放切换前后的同一段提交历史。

## 需求与实现对应

| 需求 | 实现 | 验证 |
| --- | --- | --- |
| 持续写入期间切换记录布局 | `SwitchLayout` 在写锁内仅追加一条目标布局的切换记录，随后所有写入使用新布局 | `TestRuntimeLayoutSwitchUnderContinuousWrites`、`cmd/walbench` |
| 滚动升级重启后重放同一历史 | V1/V2 记录可在同一段内并存；`Open` 先恢复尾部，再按请求布局写入切换边界 | `TestOpenUpgradePreservesHistory` |
| 旧/新布局错读为零 | 每记录独立魔数、头长、格式字节、头 CRC 与负载 CRC；切换记录声明 `from -> to` 与前一 LSN | `codec_test.go`、模糊测试、`TestCorruptLastRecordIsFatalNotSilentlyTruncated` |
| 已成功提交回退为零 | `Append`/`AppendBatch` 仅在 `fsync` 成功后返回；恢复严格校验 LSN 连续，只截断可证明未写完整的短尾 | `TestAcknowledgedWritesSurviveAbruptExit`、`TestDamagedTailIsRepairedWithoutLosingAcknowledgedPrefix` |
| 切换 ≤ 6 秒 | 切换成本是一次小记录追加和一次 fsync，不扫描、不重写 | `walbench` 实测与硬阈值 |
| 升级后首次恢复 ≤ 14 秒 | 顺序扫描、1 MiB 读缓冲、复用负载缓冲，内存有界 | `walbench -recovery-mb` |
| 切换期吞吐 ≥ 基线 72% | 写锁只覆盖一个批次的提交；切换记录与正常记录同路径 | `walbench` 持续写入窗口 |
| 额外内存 ≤ 224 MB | 批缓冲默认上限 16 MiB，单记录上限 8 MiB，扫描缓冲固定 | `walbench` RSS 采样 |

## 快速开始

```bash
# 单元测试、故障注入与竞态检测
go test -race ./...

# 完整验收：切换、持续写入、恢复、内存
go run ./cmd/walbench

# 缩短版本
go run ./cmd/walbench -baseline 1s -migration 1s -recovery-mb 64
```

默认参数会生成约 2.6 GiB 的提交历史以验证 14 秒恢复上限；本地快速检查
建议使用上面的缩短版本。

典型输出：

```text
[PASS] walbench directory=/tmp/walbench-...
  integrity : expected=683648 replayed=683648 rollback=0 misreads=0 layouts=true hash=true
  switch    : v1 -> v2 0.432 ms (limit 6000 ms)
  throughput: baseline=675.1 MiB/s migration=655.9 MiB/s ratio=0.972 (floor 0.720)
  recovery  : 683648 records, 2670.5 MiB in 2901.1 ms (920.5 MiB/s, limit 14000 ms)
  memory    : baseline=9.1 MiB peak=9.6 MiB extra=0.5 MiB (limit 224 MiB)
```

`walbench` 会实际校验每条重放记录的 LSN 前缀、记录数、布局覆盖和提交历史
哈希；任何回退、错读或切换记录缺失都会使命令返回非零。

## 使用方式

```go
w, err := wal.Open(dir, wal.Options{Layout: wal.LayoutV1})
if err != nil {
    return err
}
defer w.Close()

if _, err := w.Append([]byte("committed only after fsync")); err != nil {
    return err
}

// 写入线程持续运行时切换；调用返回后，后续记录使用 V2。
if _, err := w.SwitchLayout(wal.LayoutV2); err != nil {
    return err
}
```

滚动升级时，旧进程以 `LayoutV1` 写入并退出；新进程以
`Options{Layout: LayoutV2}` 打开同一目录，`Open` 会追加切换记录后继续写：

```go
w, err := wal.Open(dir, wal.Options{Layout: wal.LayoutV2})
```

重放只交付已提交的数据记录，切换控制记录用于校验边界：

```go
info, err := wal.Replay(dir, func(rec wal.Record) error {
    // rec.Payload 只在本次回调内有效，需要保留时必须复制。
    return apply(rec.LSN, rec.Payload)
})
```

批量提交可通过 `AppendBatch` 实现：一个批次内所有记录共用一次 fsync，
只有最后一次同步成功后才全部向调用方确认。

## 记录布局

多字节整数均为小端。两种布局的魔数不同，扫描器先看 4 字节魔数，再按对应
头长严格解码，不存在“用旧布局解释新记录”的分支。

| 字段 | V1 | V2 |
| --- | ---: | ---: |
| 魔数 | `WAL1` | `WAL2` |
| 头长 | 40 B | 56 B |
| 记录类型 | 1 B | 1 B |
| 负载长度 | 4 B | 4 B |
| LSN | 8 B | 8 B |
| 事务 ID | 8 B | 8 B |
| 时间戳 | — | 8 B |
| 头 CRC32C | 4 B | 4 B |
| 负载 CRC32C | 4 B | 4 B |
| 保留字段 | 3 B + 4 B（必须为零） | 8 B（必须为零） |

切换记录本身使用目标布局，负载为 `from`、`to`、`previous LSN`。恢复时要求
`from` 等于当前活动布局、`to` 等于记录自身的布局，且 `previous LSN` 等于
此前最后一条数据的 LSN。随后数据记录才允许使用新布局。

## 恢复与故障边界

- 段文件按名称中的单调段基址排序；数据 LSN 必须从 1 开始逐条加一。
- 最后一段末尾的短读是进程崩溃时的合法残尾，会在 fsync 后被截断。
- 头 CRC、负载 CRC、魔数或序列校验失败属于不可证明安全的损坏，默认直接
  报错，不会为了继续启动而静默丢弃可能已提交的记录。
- 非最后一段出现任何损坏都视为致命错误。
- 切换记录、数据批次均先完成写入与 fsync，再更新内存中的布局/LSN 并返回。

更完整的设计与预算分析见 `docs/DESIGN.md`。

## 目录结构

```text
internal/wal       记录编解码、分段写入、在线切换、恢复与测试
cmd/walbench       指标压测与完整性验收
docs/DESIGN.md     切换协议、崩溃语义与性能预算
scripts/verify.sh  竞态测试 + 缩短版验收
```

## 适用范围

支持旧版本记录由新版本读取，即 V1 → V2 的向前兼容。新版本写出的 V2 记录
不能再由只认识 V1 的旧二进制读取；滚动升级应先停止旧进程，再启动新进程。
