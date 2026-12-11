# WAL 分层存储在线换层设计与验收

## 1. 目标与验收映射

本实现为 WAL 段文件提供跨存储层级（例如本地 NVMe `hot` 与低成本磁盘/对象层 `cold`）的在线迁移和写层切换。验收要求与实现位置对应如下：

| 验收要求 | 实现机制 | 自动化验证 |
| --- | --- | --- |
| 记录丢失为 0 | 全局连续序号、帧 CRC、追加后 fsync、原子清单、崩溃尾帧截断、目标摘要双校验 | `TestConcurrentWritesAndBackgroundMigration`、`TestAppendReadAndRestart` |
| 重复段读取为 0 | 清单中每个段只有一个权威 `Tier`；读路径只打开该层级；迁移提交是一次原子清单翻转 | `TestMigrationReadPathOpensEachSegmentOnce` |
| 在线切换 ≤ 10 s | `SwitchWriteTier` 只封存当前段、写清单、创建新活动段，不搬运历史段 | `TestSwitchWriteTierCutoverBudgetAndContinues`、`cmd/wal-tier-demo` |
| 恢复 ≤ 15 s | `Open` 加载清单、对账中断迁移、修复活动段尾；`Recover` 顺序重放并校验 CRC/SHA-256 | `TestRecoveryWithinFifteenSeconds`、CLI `recovery_total` |
| 迁移可降至基线 50% | 全局共享字节令牌桶；迁移拷贝按块等待，前台追加不经过迁移限速器 | `TestMigrationRateLimiterPacesCopy`、CLI `-migration-rate-bps` |
| 旧段可读、新写不中断 | 迁移只处理已封存段；源文件保留；换层后新活动段在目标层创建，`Append` 不依赖迁移完成 | 并发迁移测试与 CLI 交错场景 |

## 2. 磁盘布局与帧格式

默认本地模式由 `wal.OpenLocal(dir, maxSegmentBytes, syncEachAppend)` 创建：

```text
dir/
  manifest.json                 # 原子替换的段目录与路由清单
  manifest.json.tmp              # 保存时临时文件（rename 后消失）
  tiers/
    hot/
      segment-000000000001.wal   # 初始写层
      segment-000000000002.wal
    cold/
      segment-000000000003.wal
      segment-000000000001.wal.migrate-1.tmp
```

段名稳定且跨层一致：`segment-%012d.wal`。每个帧为：

```text
magic(4) = "WAL1"
version(2) = 1
flags(2)
segment_id(8)
seq(8)                    # 全 WAL 全局连续，从 0 开始
payload_len(4)
payload(n)
crc32(4)                  # 覆盖 magic 到 payload
```

`ScanFrames` 遇到完整帧的 CRC/魔数错误会返回损坏错误；只有最后一个帧被截断时返回 `PartialTail`，恢复逻辑把活动段截断到最后一个完整帧边界。已确认返回成功的追加都已写入完整帧并按配置 fsync；未确认的在途尾帧可以被安全修复。

## 3. 清单与段状态机

`manifest.json` 保存 `NextSegmentID`、`NextSeq`、当前 `WriteTier`、切换 `Epoch` 和有序 `SegmentInfo`。清单写入采用“临时文件 → 写并 fsync → rename → fsync 目录”。

每个段的状态为：

```text
active --Rotate/Switch/Close--> sealed
sealed --MigrateSegment--> migrating
migrating --复制+双校验+rename+清单提交--> migrated
migrating --复制/校验失败或进程重启--> sealed（仍以源层为权威）
```

`SegmentInfo.Tier` 是读路径唯一使用的权威位置。迁移期间它始终保持源层；只有目标文件大小和 SHA-256 全部验证通过后，`commitMigrationCatalog` 才把它改为目标层并将状态置为 `migrated`。`SourceTier`、`TargetTier`、`TempName` 仅用于崩溃恢复和回滚。

## 4. 在线换层流程

### 4.1 追加与轮转

`WAL.Append` 在同一把互斥锁内完成序号分配、帧编码、单次写入和可选 fsync。序号由清单 `NextSeq` 单调分配；活动段达到 `MaxSegmentBytes` 后调用 `rotateToTierLocked`：

1. fsync 并关闭旧活动段；
2. 计算旧段 SHA-256、大小、首尾序号和记录数；
3. 将旧段更新为 `sealed`；
4. 分配新段 ID，在目标写层加入 `active` 条目；
5. 一次原子保存包含上述两个状态变化的清单；
6. 创建并 fsync 新段文件及层级目录。

因此轮转边界明确，且不会出现“清单已轮转但旧段未封存”或“新段已写但清单不知道”的状态。

### 4.2 写层切换

`SwitchWriteTier(target)` 的关键路径是元数据栅栏，不是数据搬运：

- 校验目标层级已注册；
- 更新 `Manifest.WriteTier` 并递增 `Epoch`；
- 封存当前活动段到旧层；
- 在目标层创建替代活动段；
- 原子保存清单；
- 返回实测 `Cutover`。

切换期间 `Append` 只在互斥锁上等待一次短临界区；没有迁移数据拷贝、没有全局暂停写入、也不要求所有历史段先迁完。切换前已存在的旧段继续按清单从原层读取；切换后的新段写入目标层。

### 4.3 后台段迁移

`MigrateAll` 根据清单快照规划所有非 active 且权威层不等于目标层的段，逐个调用 `MigrateSegment`。单段流程为：

1. 获取该段的进程内迁移锁，防止同一进程重复迁移同一段；
2. 将清单状态持久化为 `migrating`，记录源层、目标层和唯一临时文件名；
3. 从源层流式复制到目标层 `.migrate-N.tmp`，复制时计算源字节 SHA-256，并经过共享令牌桶；
4. 比较源摘要、清单大小和实际复制字节；
5. 重新打开目标临时文件计算 SHA-256，防止写入侧损坏；
6. 原子 `rename` 为正式段名并 fsync 目标目录；
7. 在短临界区内把清单权威层翻转为目标层、状态改为 `migrated` 并原子保存。

任一步校验失败都会删除临时文件、把清单回滚为 `sealed/source`，源段始终可继续服务。默认不删除源副本；这为切换后读旧层和回滚保留了物理副本。

## 5. 零丢失与零重复读取的论证

- **序号唯一且连续**：所有追加在 `WAL.mu` 内分配 `NextSeq`，帧头携带段 ID 和序号；`ReadAll` 按清单段序校验 `seq == expected`，任何缺口都会返回 `ErrSequenceGap`。
- **帧级完整性**：每条记录有 CRC32；扫描时校验，损坏中间帧不会被跳过。
- **文件级完整性**：封存段记录 SHA-256 和大小；迁移复制后同时校验源摘要与目标文件摘要，`Recover` 再次哈希所有带摘要的段。
- **崩溃尾帧修复**：活动段恢复时扫描到截断帧，只截断到最后一个完整帧边界并 fsync；完整帧 CRC 失败按损坏处理，不静默丢弃。
- **单权威路由**：读路径先取清单快照，再对每个段只调用一次 `Tier.OpenFile(info.Tier, O_RDONLY)`。它不会枚举两个 tier，也不会在迁移中同时读取源和目标。
- **提交原子性**：读者要么在清单翻转前看到源层，要么在翻转后看到目标层；已打开的旧文件句柄在 Unix 上仍可读完，新读者使用新清单。
- **物理读取计数测试**：`countingTier` 包装真实目录层，迁移后重置计数再 `ScanRecords`，断言每个段在权威层恰好打开一次、在非权威层打开零次。

## 6. 崩溃恢复窗口

`Open` 在对外返回 WAL 前执行目录对账：

| 崩溃点 | 磁盘/清单状态 | 恢复动作 |
| --- | --- | --- |
| 追加写到一半 | 活动段尾部可能有半帧 | 扫描完整帧，截断到 `ValidEnd` 并 fsync |
| 迁移复制中 | 清单为 `migrating`，目标有不完整 temp | 删除 temp，清单回滚到源层 `sealed` |
| 目标 rename 后、清单提交前 | 目标正式文件已存在，清单仍为 `migrating` | 校验大小/SHA-256；一致则补提交到目标层，不一致则删除目标文件并回滚源层 |
| 清单提交后 | 清单指向目标层，源副本保留 | 正常从目标层读取；若目标文件丢失且源摘要匹配，自动回退清单到源层 |
| 清单替换瞬间 | `manifest.json.tmp` + 原子 rename | 旧清单或新清单至少一个完整；JSON 解码失败会直接报错，不会使用半份清单 |

这些窗口由 `TestOpenReconcilesInterruptedMigration` 的两个子测试直接构造并验证。

## 7. 时限与吞吐预算

### 7.1 切换 ≤ 10 s

切换关键路径不包含历史段复制，只包含：关闭并 fsync 当前活动段、计算一个受 `MaxSegmentBytes` 限制的段摘要、一次小清单原子写、创建新段和目录 fsync。验收 CLI 在 12,000 条记录、27 个段的本机场景中测得切任务延时约 0.06–1.0 ms；Go 测试对同一 API 断言硬门槛 `10 * time.Second`。

生产部署应把 `MaxSegmentBytes` 控制在数十 MiB 到数百 MiB，并为 `manifest.json` 设置周期性快照/分代索引；当前实现的清单是单文件 JSON，适合本任务规模和单机 WAL 目录。

### 7.2 恢复 ≤ 15 s

`Open` 的必要恢复只处理清单和当前活动段；`Recover` 额外顺序扫描所有帧并校验封存摘要。本机 `TestRecoveryWithinFifteenSeconds` 使用 5,000 条记录、137 个 4 KiB 级段，测得 `Open + Recover ≈ 6 ms`；CLI 默认 12,000 条、约 1.5 MiB 逻辑数据时测得总恢复约 10 ms。测试断言总时间小于 15 s，竞态模式下也通过。

更大规模 WAL 可将 `Recover` 的段级 CRC/哈希扫描并行化，再按段 ID 和序号归并；`Open` 的活动尾修复和清单对账保持 O(活动段 + 待对账迁移)。

### 7.3 后台迁移 QoS

`RateLimiter` 是字节令牌桶，速率单位为 bytes/s，突发信用上限为 1 秒速率。`MigrateAll` 创建一个共享 limiter 并传给所有段，因此多个段的总迁移拷贝速率受同一上限约束。前台 `Append` 不获取该 limiter，迁移限速不会直接阻塞写入锁。

若实测无限制迁移基线为 `B` bytes/s，可设置 `-migration-rate-bps $((B/2))` 或 `MigrationOptions{RateBytesPerSecond: B/2}`，把后台迁移压到基线 50%。`TestMigrationRateLimiterPacesCopy` 以 1 MiB/s 迁移 633,600 字节，实测约 605 ms、1.047 MiB/s。

## 8. 使用示例

```go
import "github.com/lsafjasf/20261212/internal/wal"

w, err := wal.OpenLocal("/var/lib/wal", 64<<20, true)
if err != nil {
    return err
}
defer w.Close()

seq, err := w.Append([]byte("committed record"))
if err != nil {
    return err
}
_ = seq

// 在线把新段的写层切到 cold；当前活动段先在 hot 封存。
switchReport, err := w.SwitchWriteTier(wal.DefaultColdTier)
if err != nil {
    return err
}
_ = switchReport.Cutover

// 后台把已封存的旧 hot 段迁到 cold，并限制为基线的 50%。
summary, err := w.MigrateAll(ctx, wal.DefaultColdTier, wal.MigrationOptions{
    RateBytesPerSecond: 8 << 20,
})
if err != nil {
    return err
}
_ = summary

records, audit, err := w.ReadAll()
if err != nil {
    return err
}
if audit.DuplicateSegmentReads != 0 {
    return fmt.Errorf("duplicate segment reads: %d", audit.DuplicateSegmentReads)
}
_ = records
```

自定义层级只需实现 `wal.Tier`（`OpenFile/Stat/Rename/Remove/SyncDirectory`），例如把对象存储适配为文件式 `File`。注册到 `wal.Config.Tiers` 后，清单、迁移、恢复和读取逻辑不变。

## 9. 验证命令与本机结果

```sh
go test ./...
go test -race -count=1 ./...
go test -cover ./internal/wal
go run ./cmd/wal-tier-demo
go run ./cmd/wal-tier-demo -json -migration-rate-bps 1048576
```

本机环境：Go 1.27.4、Linux amd64、容器临时文件系统。默认 CLI（12,000 条、8 个写入协程、64 KiB 段阈值、16 MiB/s 迁移上限）的一次代表性结果：

```text
records written    12000
switch cutover     ~0.06–1.0 ms（预算 10 s，pass=true）
recovery total     ~10 ms（预算 15 s，pass=true）
read audit         segments=27 catalog=27 duplicate=0 gaps=0 payload_mismatches=0 checksum_failures=0
final tier counts  cold=27
RESULT: PASS
```

`go test -race -count=1 ./...` 通过；`internal/wal` 覆盖率约 66.5%，未覆盖部分主要是测试替身和少量防御性错误路径。

## 10. 边界与部署注意

- 当前实现是单进程 WAL 引擎；多个进程同时写同一目录需要外部 leader 或控制面保证只有一个 writer，清单本身用原子替换防损坏，但不提供跨进程分布式锁。
- 默认保留源层段副本；确认迁移稳定和回滚窗口结束后，可由运维或保留策略显式删除源文件。删除前应检查清单权威层和 `Recover` 结果。
- `SyncEachAppend=true` 提供进程崩溃和文件系统语义下的强持久化；若只需要进程内性能，可设为 false，但掉电持久性应由存储层保证。
- 对象存储 tier 需要提供原子 rename 或“复制到最终 key + 清单提交”的等价语义；若没有 rename，可在适配层用 copy/delete 并依赖清单恢复对账。
- 时序阈值应在目标硬件、真实段大小和清单规模上用 `cmd/wal-tier-demo` 复测；代码中的测试门槛是防回归下限，不是替代生产压测。
