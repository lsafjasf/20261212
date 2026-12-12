# PitBackup：LSM 在线一致性时点备份

无第三方依赖的 Go LSM 原型，为持续写入与压缩交错的在线运行模式提供一致性时点备份。
备份在一个序列号栅栏上冻结视图：导出的每个键只包含该时点的一个获胜版本，备份与同一
源快照逐键一致，已删除键不会在备份或恢复后复活。

## 需求对应

| 题面要求 | 实现 | 验证 |
| --- | --- | --- |
| 在线模式，写入与压缩交错时导出一个一致键版本 | 栅栏短临界区冻结 memtable、pin 全部 SST；导出走不可变源的 `(key,seq)` 归并折叠 | `TestConcurrentWritesCompactionAndBackups`（4 写线程 + 压缩循环 + 3 次备份，`-race`） |
| 备份与源快照差异为零 | `BackupWithSnapshot` 与 `Snapshot.DumpLive` 共用 `winnerIterator`；压测另用序列号操作日志做独立 oracle | `TestBackupEqualsSourceSnapshot`；报告门 `consistency_diff_zero` |
| 已删除项复活为零 | 墓碑参与归并折叠、压缩永久保留墓碑、旧文件靠引用计数延迟删除；恢复只写存活键 | `TestBackupDeletedKeysNeverResurrect`；门 `deleted_resurrection_zero` + 恢复逐值比对 |
| 十亿键 30 分钟完成 | 流式块格式 + k-way 堆归并 + 零拷贝获胜传递；收敛稳态导出吞吐作为门禁口径，交错最慢吞吐作诊断；提供 `-keys 1000000000` 入口 | 默认 200k 稳态外推 6.4 分钟；200 万键实测稳态外推 16.1 分钟，均 ≤ 30 分钟，见 `docs/benchmark.json`、`docs/benchmark-large.json` |
| 前台写 p99 ≤ 150 ms | 写路径只做 WAL 追加 + 内存提交；刷盘/压缩/导出异步，重活不持提交锁 | 8 写线程交错压测 p99 约 1 ms，门 `write_p99_overlap_limit` |
| 额外空间 ≤ 活跃数据 10% | 紧凑单版本导出分片（uvarint 长度 + 块 CRC + MANIFEST）；`ExtraRatio=(BackupBytes-LogicalBytes)/LogicalBytes` | 16B 键/128B 值实测约 2.1%；`TestBackupSpaceOverheadUnderTenPercent` |

## 快速开始

```bash
# 格式、vet、单元/语义测试、race、默认规模验收（约 10–30 秒）
make verify

# 或分步
go vet ./...
go test ./... -count=1
go test -race ./... -count=1
go run ./cmd/backupbench -json artifacts/verification.json

# 几秒的冒烟验收
go run ./cmd/backupbench -keys 20000 -writes 40000 -writers 4 -json /tmp/smoke.json

# 200 万键 / 400 万写的更大实测
go run ./cmd/backupbench -keys 2000000 -writes 4000000 \
  -value-bytes 128 -backups 3 -json docs/benchmark-large.json \
  -dir artifacts/run/scale-2m -keep
```

`make verify` 中任何门禁失败都会非零退出；JSON 报告的 `gates` 是逐项结果，`pass`
是总判定。

## API

```go
opts := lsm.DefaultOptions("/var/lib/pitbackup/engine")
opts.MemtableBytes = 8 << 20
opts.CompactionInterval = 25 * time.Millisecond // 0 表示只用显式 Compact*
engine, err := lsm.Open(opts)
if err != nil {
    return err
}
defer engine.Close()

seq, err := engine.PutVersion([]byte("user:42"), []byte("value")) // 序列号即栅栏参照
_, _ = seq, err
if err := engine.Delete([]byte("user:7")); err != nil {
    return err
}
value, found, err := engine.Get([]byte("user:42"))
_, _, _ = value, found, err

// 方式一：内部栅栏，导出一个一致时点备份。
info, err := engine.Backup("/var/backups/pit-0001")
if err != nil {
    return err
}
fmt.Printf("seq=%d keys=%d extra=%.2f%%\n", info.SnapshotSeq, info.KeyCount, info.ExtraRatio)

// 方式二：先取快照，源继续写入/压缩后再导出同一视图（差异为零的关键用法）。
snap, err := engine.Snapshot()
if err != nil {
    return err
}
defer snap.Close()
_, _ = engine.CompactAll()
if _, err := engine.BackupWithSnapshot("/var/backups/pit-0002", snap); err != nil {
    return err
}

// 流式核对与恢复。
diff, _ := lsm.CompareBackupToMap("/var/backups/pit-0001", expectedMap, deletedSet)
restored, err := lsm.RestoreBackup("/var/backups/pit-0001", "/var/lib/pitbackup/restored")
_, _ = restored.Dump()
_ = restored.Close()
```

`Put`/`Delete` 是 `PutVersion`/`DeleteVersion` 的无序列号包装；`Snapshot`、
`Backup`、`BackupWithSnapshot`、`CompactOnce`、`CompactAll`、`Flush`、`Stats`
均可与写线程并发使用。`Snapshot.Close` 释放 pin；备份内部自建的快照在导出后自动关闭。

## 目录

```text
go.mod                         仅依赖标准库
Makefile scripts/verify.sh     一键格式/vet/测试/race/验收
internal/lsm/
  types.go metrics.go          Options、Stats、分位数
  entry.go codec.go            版本记录、排序、CRC 表与帧常量
  wal.go                       WAL 段追加/重放/撕裂尾忽略
  memtable.go                  保留全部版本的内存表与排序源
  sstable_writer.go sstset.go 块式 SST 写入、块 CRC、稀疏索引、多文件切分
  sstable_reader.go            尾部索引打开、块流式源、块内点查
  merge.go                     k-way 堆归并与快照获胜折叠
  engine.go write.go flush.go  打开/恢复、提交栅栏、异步刷盘、生命周期
  snapshot.go                  快照句柄与表 pin
  compaction.go                L0/L1 策略与全量收敛、原子安装、引用计数删除
  backup.go backup_reader.go   备份格式/清单/导出、流式读取/比对/恢复
  *_test.go                    语义、恢复、空间、并发交错与 race 测试
cmd/backupbench/               门禁验收器与 JSON 报告
docs/DESIGN.md                 不变量、一致性证明、指标与边界
artifacts/verification.json    make verify 生成的本机验收报告
```

## 实测结果

本机：WSL2 Ubuntu 26.04，Go 1.27.4，Intel Core Ultra 7 265K（20 逻辑核），
15 GiB 内存，数据盘为本地 ext4。`bash scripts/verify.sh` 全绿（gofmt、vet、
`go test ./...`、`go test -race ./...`、默认规模验收），完整 JSON 见
[`docs/benchmark.json`](docs/benchmark.json)。

默认验收负载：200,000 个 16 B 键、128 B 值，8 个写线程共 400,000 次变更
（25% 删除）；压缩驱动每 40 ms 跑一次有界 `CompactOnce`（L0→L1），每 50 拍
一次 `CompactAll` 全量收敛。备份在写入进度 20%/80% 时各做一次，备份后用序列号
oracle 逐键比对并把备份恢复到新引擎；负载结束、层级收敛后再做一次稳态导出作为
规模门禁的吞吐口径。

| 指标（默认 200k 验收，`docs/benchmark.json`） | 实测 | 门禁 |
| --- | ---: | ---: |
| 两次交错备份差异（缺失/多余/不一致） | 0 / 0 / 0 | 0 |
| 删除项复活 | 0 | 0 |
| 备份恢复逐值比对 | 两次均通过 | 通过 |
| 前台写 p99（全部 400k 样本） | 0.712 ms | ≤ 150 ms |
| 备份窗口相交写样本 p99 | 0.705 ms（96,811 样本） | ≤ 150 ms |
| 最大额外空间比 | 2.098% | ≤ 10% |
| 稳态导出吞吐 / 十亿键外推 | 2,617,945 keys/s / 382 s（6.4 分钟） | ≤ 1800 s |
| 交错期最慢备份外推（诊断值） | 1,044,514 keys/s / 957 s（16.0 分钟） | 参考 |

200 万键 / 400 万写 / 3 次备份的更大规模运行（共享主机高负载期间）见
[`docs/benchmark-large.json`](docs/benchmark-large.json)：三次交错备份各比对
157–183 万键，差异与复活均为 0，恢复通过；相交写 p99 0.836 ms（298 万样本），
空间比 2.096%；收敛后稳态导出 1,036,447 keys/s，十亿键外推 965 s（16.1 分钟）。
该运行还验证了备份分片超过 64 MiB 后的滚动（每个备份 4–5 个分片）。

这些数字验证机制和回归门禁，不是其他机器或真实块设备上的生产延迟；外推假设
吞吐随键数线性且导出为顺序流式，正式结论应在目标机器用 `-keys 1000000000`
全规模复跑。

## 设计要点与边界

一致性来自序列号栅栏 + 不可变代 + 表 pin：栅栏临界区只做序列号读取、memtable
冻结和引用计数；导出在锁外经 k-way 归并按 `(key, seq)` 折叠出每个键的唯一获胜
版本。压缩保留墓碑、每键只留最新版本，旧 SST 靠快照 pin 延迟删除，因此压缩与
备份交错不会产生混合版本或删除复活。详细证明、锁顺序、空间/延迟/规模口径和
恢复路径见 [`docs/DESIGN.md`](docs/DESIGN.md)。

这是无第三方依赖的单机验收原型：没有 Bloom filter、块缓存、生产级压缩调度和
MANIFEST 版本集；WAL 默认不逐写 fsync（`Options.SyncWrites=true` 可开启）。
十亿键/30 分钟的正式结论应在目标机器上用 `-keys 1000000000` 全规模复跑。
