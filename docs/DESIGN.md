# LSM 在线一致性时点备份设计

## 1. 目标与不变量

在一个持续写入、memtable 刷盘和多层压缩交错进行的单机 LSM 上，提供在线时点备份：
备份导出的每个用户键恰好包含快照序列号上的一个获胜版本；备份与同一时点的源快照逐键一致；
快照前已删除的键不会在备份或恢复后复活。验收门禁为：

| 要求 | 门禁 |
| --- | --- |
| 备份与源快照差异 | 0（缺失 + 多余 + 值不一致） |
| 已删除项复活 | 0 |
| 十亿键导出耗时 | 线性外推 ≤ 1800 s（30 分钟） |
| 备份+压缩交错期前台写 p99 | ≤ 150 ms |
| 备份额外空间 | ≤ 活跃逻辑数据量的 10% |

实现保持以下不变量：

1. 每次变更在提交锁内分配单调递增序列号；`PutVersion`/`DeleteVersion` 把该序列号返回给调用方，
   基准的独立操作日志按序列号重放，得到备份栅栏的确切期望视图。
2. 快照栅栏是一个很短的临界区：读当前序列号、冻结活动 memtable、收集并 pin 当前全部 SST。
   重的归并和导出在锁外进行，只读取不可变代。
3. SST 一旦发布就不可变；压缩产出新文件并在提交锁内原子替换层级列表，旧文件只有在所有 pin
   释放后才 unlink（Linux 下路径删除与已打开引用无关，本实现直接用引用计数保证路径仍在）。
4. 归并顺序固定为 `(key 升序, seq 降序)`。对快照序列号 `S`，每个键遇到的第一条 `seq <= S`
   的记录就是该时点的获胜版本；它是墓碑则该键不进备份。
5. 压缩每个键只保留最新版本（put 或墓碑），但永远保留墓碑。墓碑随压缩逐层传播，
   因此任何一轮压缩都不可能让已删除键复活。
6. 备份目录以 `MANIFEST` 为提交标记，分片先写 `.tmp` 再改名，`MANIFEST.tmp` 原子改名；
   没有完整 MANIFEST 的目录不会被 `OpenBackup` 接受。

## 2. 组件与数据流

```text
Put/Delete (commit mu)
  ├─ seq++ → WAL 段追加 (CRC32C 帧)
  ├─ versioned memtable.add（保留同一代内全部版本）
  └─ memtable 达阈值 → freeze：换新 memtable、轮转 WAL、入 frozen FIFO、唤醒 flush worker

flush worker（单 goroutine，FIFO 排空）
  └─ memtable 排序 → 流式 SST（64 KiB 块 + 块 CRC + 尾部稀疏索引）→ rename 发布
     → 提交锁内挂到 L0、移出 frozen → 关闭并删除该代 WAL

compaction（compactMu 串行；后台 tick 或显式 CompactOnce/CompactAll）
  └─ 多源 k-way 堆归并 → 每键取最新 → sstSet 按目标大小切分 → 锁内原子安装
     → 旧表标记 removed，refs==0 立即 unlink，否则等 Snapshot.Close 的 unpin

Snapshot() 栅栏
  └─ 冻结活动 memtable；快照持有 frozen 中全部不可变 memtable 指针 + 当前所有 SST 的 pin

Backup(dir) / BackupWithSnapshot(dir, snap)
  └─ snapshot.Iterate()：mem 源 + 表源的 k-way 归并 → winnerIterator 按 S 折叠
     → 紧凑导出分片（uvarint 长度 + 键值，块头带长度与 CRC）→ MANIFEST（计数/字节/比率）

OpenBackup → BackupReader 流式校验读取；RestoreBackup 经正常 Put 生产路径装入新引擎
```

代码入口：`internal/lsm/engine.go`（打开/恢复/生命周期）、`write.go`（提交与栅栏）、
`memtable.go`（版本内存表）、`wal.go`（WAL 段与撕裂尾）、`sstable_writer.go`/
`sstable_reader.go`（块格式、索引、流式源与点查）、`merge.go`（堆归并与获胜折叠）、
`compaction.go`（压缩与原子安装）、`snapshot.go`（快照与 pin）、`backup.go`/
`backup_reader.go`（导出格式、比对与恢复）、`metrics.go`（分位数）。

## 3. 一致性为什么成立

备份有两条互相独立的核对路径，基准和测试同时使用：

- **同源快照路径**：`snap := engine.Snapshot()` 后继续写入并多次 `CompactAll`，
  再 `engine.BackupWithSnapshot(dir, snap)`。备份与 `snap.DumpLive()` 走同一个
  `winnerIterator`，只是一个落盘、一个成 map；`TestBackupEqualsSourceSnapshot`
  逐键比较，差异必须为 0。
- **独立 oracle 路径**：压测中每个 `PutVersion/DeleteVersion` 返回的序列号连同
  键值进入线程安全操作日志。备份返回 `SnapshotSeq` 后，按序列号排序重放全部
  `seq <= S` 的操作得到期望 map 与墓碑集合，再用 `CompareBackupToMap` 流式比对
  备份分片。`TestConcurrentWritesCompactionAndBackups` 在 4 写线程、压缩死循环和
  3 次备份交错下覆盖该路径，并开启 `-race`。

栅栏线性化：提交路径在 `e.mu` 写锁内完成 `seq++`、WAL 追加和 memtable 更新；
`Snapshot` 栅栏也取同一把写锁读取 `e.seq` 并冻结 memtable。因此序列号 ≤ S 的变更
在栅栏前已完成提交且进入被快照持有的不可变代；序列号 > S 的变更只进入栅栏后的新
memtable 或新文件，不会出现在快照源集合里。

删除复活的三道防线：归并折叠时墓碑作为该键的获胜版本会被跳过（不写入备份）；
压缩输出保留墓碑且每键只留最新版本，旧文件在 pin 释放前不会被删除；恢复备份时
`RestoreBackup` 只写入存活键，墓碑不进入导出格式。

## 4. 锁与并发

- `e.mu sync.RWMutex` 保护序列号、closed、活动/冻结 memtable 指针、层级列表、
  表的 `refs/removed` 和计数器。提交与栅栏取写锁；`Get` 的内存部分取读锁，
  表文件读取在 pin 之后于锁外进行。
- 压缩用独立的 `compactMu` 串行化；重归并和写文件不持有 `e.mu`，只在收集输入、
  原子安装和标记旧表时短暂取锁。后台 tick 与显式 `CompactAll` 不会重叠压缩。
- flush worker 单 goroutine 从 `frozen` FIFO 队首排空；生产者在锁内只追加任务并
  向容量 1 的 `flushWake` 非阻塞发信号，绝不在持锁时等待 worker，因此不存在
  “生产者持锁等队列、worker 等锁安装”的环。
- 快照扫描不持 `e.mu`：栅栏后所有 mem 代只读，SST 不可变且被 pin；文件句柄由
  流式源各自打开并在 `Close` 释放。

## 5. 空间预算

备份目录只包含一个逻辑版本集合，分片记录格式去掉了序列号和 kind：
`uvarint(keyLen) + key + uvarint(valueLen) + value`，每 64 KiB 块加 8 字节
`[长度][CRC32C]` 头，MANIFEST 携带分片元数据。指标定义：

```text
LogicalBytes = Σ (len(key) + len(value))        # 栅栏获胜存活键
BackupBytes  = Σ shard 文件字节 + MANIFEST 字节
ExtraRatio   = (BackupBytes - LogicalBytes) / LogicalBytes
```

16 B 键 + 128 B 值的验收负载下，每条记录的长度前缀约 2–3 B，加上块头和清单，
实测 `ExtraRatio ≈ 2.1%`，低于 10% 门禁。快照 pin 保留的栅栏期旧文件属于快照
自身的一致数据集；压缩新产物位于活动目录，不重复计入备份目录的额外开销。

## 6. 写延迟与十亿键外推

前台写只做一次 WAL 顺序追加（默认不 fsync）、一次 map/版本追加和内存记账；
memtable 达阈值后的冻结只做指针交换和一次 WAL 段创建，刷盘与压缩全部异步。
基准用 8 个写线程在压缩驱动（每 40 ms 一次有界 `CompactOnce`，每 50 拍一次
`CompactAll`）和备份导出重叠时记录每次调用耗时，并单独统计调用区间与备份
窗口相交的样本。默认 200k 键 / 400k 写的最终验收中，全部样本 p99 为
0.712 ms，备份窗口相交样本 p99 为 0.705 ms，远低于 150 ms。

规模口径分两层，报告同时给出：

- **门禁口径（稳态导出）**：交错负载结束后先 `CompactAll` 收敛层级，再做一次
  无并发写入的备份，用其导出吞吐 `SteadyKeysPerSecond` 计算
  `SteadyProjectedBillionSeconds = 1e9 / SteadyKeysPerSecond`，门禁 ≤ 1800 s。
  默认 200k 规模实测约 2.62M keys/s，外推 382 s（6.4 分钟）；200 万键规模在
  共享主机高负载下实测约 1.04M keys/s，外推 965 s（16.1 分钟）。
- **诊断口径（交错期最慢备份）**：直接取负载中各次在线备份的最慢吞吐外推。
  默认规模为 1.04M keys/s（957 s，16.0 分钟）；200 万键、压缩源较多且主机
  繁忙时降到约 176k keys/s（约 95 分钟），说明源代数量和磁盘争用会放大
  交错导出成本，这也是调度器应及时做 L0→L1 收敛的原因。

两个数字都是线性容量外推，不是真的跑了十亿键；`cmd/backupbench
-keys 1000000000` 提供正式全规模入口，键值尺寸可用 `-key-bytes`、
`-value-bytes` 调整。

## 7. 恢复与损坏处理

`Open` 先读取全部 SST 尾部索引并做一次全块 CRC 获胜扫描，重建序列号高水位和
活动字节账；随后按 id 顺序重放 `wal-*.log`，每个未完成代刷成 L0 SST 并删除段。
WAL 帧带 CRC32C，尾部短读视为撕裂写忽略，中段校验失败直接报错。启动时清理
`*.tmp`。备份读取逐块校验 CRC，MANIFEST 缺失或格式不符返回 `ErrBadBackup`。

## 8. 边界

这是无第三方依赖的单机验收原型：没有 Bloom filter、块缓存、压缩层级调度策略、
MANIFEST 版本集和多进程协调；WAL 默认不逐写 fsync。压缩策略是“L0≥2 合并
L0+L1”和 `CompactAll` 全量收敛两种确定性路径，墓碑永久保留以换取删除语义的
简单可靠。十亿键/30 分钟是基于本机交错吞吐的线性外推，真实块设备、磁盘和
键值分布下需要用 `-keys 1000000000` 做全规模实测。
