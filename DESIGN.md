# LSM 在线外部有序数据段摄入设计（UID 4-0074）

## 1. 需求与验收口径

本设计在一个无外部依赖的 Go 标准库实现中落地“在线外部有序数据段模式”：批量导入把已经按用户键排序的数据流单遍写成不可变段，并在数据库持续接收点写、后台压缩的同时原子发布。

| 编号 | 需求 | 设计与验证口径 |
| --- | --- | --- |
| R1 | 批量导入与持续点写、压缩交错 | 导入构建不持有写锁或版本锁；点写只走 WAL + MemTable；压缩在独立合并流程中构建输出，提交时才切换版本 |
| R2 | 每个键只有一个最新可见版本 | 全局单调 `Seq`；读路径合并 active/immutable MemTable 与全部 Segment，同键取最大 `Seq`，墓碑屏蔽旧值 |
| R3 | 重复摄取为零 | 每个导入可带持久化 `ID`；清单保存幂等记录，重试直接返回原 `SegmentID/Seq`，不再追加段 |
| R4 | 旧值回退为零 | 发布、压缩、恢复均以序列号和原子清单为准；压缩保留合并后的最新记录与墓碑，测试覆盖交错后压缩、重开和重复压缩 |
| R5 | 十亿键 40 分钟完成 | 顺序段写入 + 稀疏索引 + 批量 CRC；基准记录键/秒并线性外推，另提供真实十亿键后台验证产物 |
| R6 | 写 p99 ≤ 150 ms | 点写路径仅分配序列号、顺序 WAL、更新并发 map；`cmd/lsmbench` 用 8 writer 采样，单元测试也强制 p99 门限 |
| R7 | 导入期间压缩吞吐下降 ≤ 25% | 同一压缩负载分别在无导入和并发导入下测量 keys/s，要求 `contended/baseline >= 0.75` |
| R8 | 临时空间 ≤ 导入量 12% | 输入本身有序，不做外排/多路归并落盘；段只写一次，`TempSpace` 分类统计 `.tmp`、孤儿段和过期文件 |

## 2. 总体架构

```text
Ordered Source (external sorted stream)
        │  Record{Key,Value,Tombstone}
        ▼
IngestService ── allocate IngestSeq ──> SegmentWriter
        │                                      │  sorted records + CRC + sparse index + footer
        │                                      ▼
        │                         segment-<id>.seg.tmp → rename .seg
        │                                      │
        ▼                                      ▼
IdempotencyRecord ──> Manifest (MANIFEST.json atomic replace + fsync)
                                      │
                                      ▼
                         atomic.Pointer[Version]
                    ┌─────────────────┼──────────────────┐
                    ▼                 ▼                  ▼
             MemTable(s)       Ingest/Flush Segments   Compaction
                    └─────────────────┼──────────────────┘
                                      ▼
                         Get / ScanLatest sequence merge
```

核心包位于 `lsm/`，基准命令位于 `cmd/lsmbench/`。模块仅使用 Go 标准库，`go test ./...`、`go test -race ./lsm` 和 `go vet ./...` 均可离线运行。

## 3. 序列号与线性化顺序

数据库维护进程内原子递增的 `seq`，打开时从清单最大段序列号和 WAL 最大帧序列号恢复。

- 点写 `Put/Delete` 在提交时取得唯一 `Seq`，先写 WAL，再放入当前 MemTable。
- 一次在线导入在开始流式构建前取得一个 `IngestSeq`，该批所有记录继承同一序列号。这把整批导入线性化到“导入开始时刻”：
  - `Seq < IngestSeq` 的既有提交被导入值覆盖；
  - 导入开始后取得更大 `Seq` 的点写覆盖导入中的同键值；
  - 导入提交只让段进入版本，不重写、不阻塞正在进行的点写。
- 段内每条记录仍保存实际 `Seq`；压缩输出保留该序列号，因此后续压缩不会改变新旧关系。

确定性测试 `TestIngestInterleavesWithPointWritesBySequence` 使用阻塞源：导入取得 `Seq=1` 并停在第一条记录前，测试随后写入偶数键（`Seq=2..51`），释放导入后断言偶数键为新点写值、奇数键为导入值，再执行压缩和重开复验。

## 4. 不可变有序段格式

段文件一次写入、多次读取，布局为：

```text
Header (20B): magic "LSMSEG01" | format version | flags | segment ID
Records:      u32 payloadLen | payload | u32 CRC32(payload)
Index block:  repeated uvarint(keyLen) | key | uvarint(recordOffset)
Footer (38B): indexOffset | indexCount | indexCRC | segmentID | version | magic
```

记录 payload 包含 `Seq`、tombstone flag、键长、值长、键和值。每个记录帧有 CRC32；索引块有 CRC32；footer 固定并包含段 ID 与 magic。打开段时校验头部、footer、ID、长度和索引 CRC；点查通过稀疏索引（默认每 32 条一个锚点）定位起始记录，再顺序扫描到目标键。

写入器要求键非递减。严格模式遇到相邻重复键返回 `ErrDuplicateKey`；`CoalesceDuplicates=true` 时保留相邻重复键中的最后一条。乱序流返回 `ErrOutOfOrder`，失败时删除未发布临时文件。

## 5. 原子发布、清单与恢复

每个提交点只做一次清单快照替换：

1. 段数据写入 `segment-<id>.seg.tmp`，`Finish` 写入索引/footer 并 `fsync` 文件。
2. `rename` 为 `segment-<id>.seg`，并 `fsync` 目录。
3. 在 `commitMu` 内把新 `SegmentMeta` 和幂等记录追加到 `ManifestData`。
4. 写 `MANIFEST.json.tmp`、`fsync`、`rename` 为 `MANIFEST.json`，再 `fsync` 目录。
5. 用 `atomic.Pointer[Version]` 切换不可变版本；读路径只看到完整旧版本或完整新版本。

清单是段集合和导入幂等表的唯一权威。打开时：

- 读取 `MANIFEST.json` 并构造 `Version`；
- 删除所有 `*.tmp` 和清单未引用的 `*.seg`，清理 rename 后、清单提交前崩溃产生的孤儿段；
- 顺序重放所有 `wal-*.log`，CRC 正确的完整帧进入恢复 MemTable；末尾撕裂帧按崩溃尾处理并停止；
- 若恢复 MemTable 非空，先刷成一个段并提交清单，再删除旧 WAL；
- 从清单段最大 `MaxSeq` 与 WAL 最大序列号恢复全局序号。

点写 WAL 帧复用同一记录编码和 CRC。默认 `SyncWAL=true` 时每次追加后 fsync；基准可显式关闭以测量纯引擎吞吐，持久性语义由配置选择。

## 6. 点查、扫描与压缩仲裁

`Get` 在 `readGate.RLock` 下取得当前 `Version` 和 MemTable 快照，然后依次考虑 active MemTable、immutable MemTable 和键范围命中的 Segment。每个候选产生一个带 `Seq` 的 `Entry`，最终选择最大序列号；若胜出记录是 tombstone，则返回 `NotFound`。

全量扫描使用 k-way 堆合并：

- 主键按字节升序；
- 同键按 `Seq` 降序；
- `LatestIterator` 折叠同键后续版本，只输出最新记录。

压缩把当前所有段（以及 `CompactAll` 先刷出的 MemTable）合并为一个新段：

- 构建期间旧版本和旧文件保持可读，导入和刷盘可以继续新增段；
- 提交时在 `commitMu` 中从清单移除输入段、追加输出段，并原子切换 Version；
- 若压缩构建期间有新导入/刷盘段加入，提交只替换本次输入集合，新段保留；输出仍保留 tombstone，防止新加入的旧序列号段造成回退；
- 版本切换后，`readGate.Lock` 等待已开始的点读结束，再关闭缓存 reader 并 unlink 输入文件。

后台循环按 `CompactionInterval` 检查刷盘和段数阈值；`compactionMu.TryLock` 保证显式压缩与后台压缩不会重叠。该参考实现采用全量合并以保证可验证性；生产化可替换为分层/leveled 选择和范围压缩，序列号仲裁与发布协议不变。

## 7. 幂等与“重复摄取为零”

`IngestOptions.ID` 是持久化幂等键。调用开始时若清单已有该 ID，直接返回原 `SegmentID`、`Seq` 和元数据，不构建新段、不增加可见副本。同一 ID 在进程重启后仍生效（测试覆盖重开后重试）。

需要区分两种“重复”：

- 同一导入任务/重试使用同一 `ID`：精确幂等，第二次为 `Reused=true`；
- 同一数据集以新 `ID` 再导入：这是一个更新的批量版本，会获得更大 `Seq`，读路径只返回新值；旧段在后续压缩中合并淘汰，不会让读结果出现两个并列最新版本。

段内重复键由排序输入和可选 coalesce 策略处理；压缩合并也会折叠同键版本。

## 8. 临时空间与压缩 QoS

因为导入源已经是外部有序流，导入器不需要排序缓冲区或多路归并临时文件：数据帧直接写入目标段，索引随写入生成，因此没有“导入量之外的排序溢出副本”。

`DB.TempSpace()` 将目录文件分为：

- `LiveBytes`：当前 Version 清单引用的段；
- `StagingBytes`：正在构建或已 rename、尚未完成清单发布的段（通过 staging 路径集合跟踪 tmp/final 两个名字）；
- `ExtraBytes`：未跟踪 `.tmp`、清单未引用 `.seg` 等真正孤儿/过期空间；
- `WALBytes`、`ManifestBytes`、`TotalBytes`。

基准采样器每 2 ms 调用一次 `TempSpace()`，记录峰值。验收门限使用 `ExtraBytes / ImportLogicalBytes <= 0.12`；被跟踪的发布中段就是导入数据本身的一次落盘，不计为额外 scratch。压缩输入段在提交后才删除，删除前仍属于 live/替换集合，不会产生长期堆积。

压缩吞吐对照使用相同的 200k/1m/2m 键数据集和 8/16/32 个预置段：

1. 独立 DB 无导入，计时 `CompactAll`，得到 baseline keys/s；
2. 另一 DB 预置相同数据，启动 `CompactAll` 后立即并发运行有序导入；
3. 计算 `ratio = contendedKeysPerSecond / baselineKeysPerSecond` 和 `drop = max(0, 1-ratio)`；
4. 门限为 `ratio >= 0.75`（下降不超过 25%）。

## 9. 验证与证据

运行：

```sh
gofmt -w lsm cmd
go test ./... -count=1
go test -race ./lsm -count=1
go vet ./...
make bench
```

关键自动化用例：

- `TestSegmentWriterReaderRoundTrip`：格式、稀疏索引、iterator、墓碑；
- `TestSegmentDetectsCorruptRecord`：记录 CRC 损坏必须报错；
- `TestIngestIdempotentCompactionAndReopen`：幂等重试、两次导入仲裁、压缩、重开、重启后幂等；
- `TestIngestInterleavesWithPointWritesBySequence`：阻塞源确定性验证导入/点写交错；
- `TestIngestRejectsDuplicateAndOutOfOrder`：严格重复、coalesce、乱序失败且无残留；
- `TestConcurrentWritersIngestScanAndCompaction`：8 writer + 导入 + 压缩 + 全量扫描键数/值；
- `TestWALReplayAndRecoveryFlush` / `TestReplayTruncatedTail`：WAL 恢复与撕裂尾；
- `TestWriteP99BudgetUnderConcurrentLoad`：20k 并发写 p99 ≤ 150 ms；
- `TestTempExtraSpaceAfterIngestAndCompaction`：导入和压缩后无额外临时字节。

机器可读基准产物：

- `artifacts/bench.json`：默认 200k 导入 + 200k 点写 + 200k 压缩对照（WAL fsync，tmpfs）；
- `artifacts/bench-1m.json`：100 万导入 + 100 万点写 + 100 万压缩对照；
- `artifacts/bench-10m.json`：1000 万导入 + 50 万点写 + 200 万压缩对照（工作区 ext4，WAL 不逐写 fsync）；
- `artifacts/bench-1b.json`：真实十亿键运行产物；导入 `939.45 s`（`15.66 min`），全量扫描 `1,000,100,000` 键且零不匹配。

`bench-1b.json` 是实际十亿键运行，不是外推；其他小规模产物中的 `projected_one_billion_minutes` 是按实测速率做的容量估算，不代表对所有硬件、值大小和后台负载的保证。复现十亿键运行：

```sh
./bin/lsmbench -dir artifacts/bench-full -sync-wal=false \
  -keys=1000000000 -point-writes=100000 -writers=8 \
  -compact-keys=1000000 -compact-chunks=16 \
  -contention-keys=1000000 -value-bytes=64 \
  -json artifacts/bench-1b.json
```

## 10. 边界与后续生产化

当前实现是可运行的参考引擎和验收骨架，刻意保持标准库、单进程、易审计。生产集成时建议追加：

- WAL group commit 与 fsync 批处理，进一步降低高并发持久写 p99；
- 目录文件锁，禁止两个进程同时打开同一 DB；
- 长生命周期 Snapshot 引用计数，替代当前点读 `readGate` 短临界区；
- Leveled/FIFO 压缩和按范围选择，避免全量合并的写放大；
- 导入/压缩共享 I/O 令牌桶与自适应限速，在慢盘上稳定保证压缩比例；
- Block Cache、Bloom Filter、列族/租户前缀和更完整的故障注入测试。

这些增强不改变本文的核心仲裁不变量：**全局序列号决定同键最新版本，清单原子发布决定段集合，压缩只折叠已被合并覆盖的旧版本。**
