# countermerge — 运行时可加合并读取的分段计数器存储

`countermerge` 是一个零第三方依赖的 Go 计数器存储原型。写入以追加记录形式进入
历史片段；运行时可启用可加合并读取，后台压缩把多个已密封片段合并为一个聚合片段。
持续写入、压缩切换和进程重启后，`MergeAll` / `MergeGet` 都能从历史片段稳定重建
累计值，不会把并发读取暴露到压缩发布中间态。

## 需求与实现对应

| 需求 | 实现 | 验证 |
| --- | --- | --- |
| 运行中启用可加合并读取 | `Options.MergeRead` 或 `Store.EnableMergeRead()`；点读走累计合并视图，全量读返回合并 map | `TestAddMergeRuntimeSwitchCompactionAndRestart`、并发验收 |
| 持续更新后由历史片段重建 | 每条 `Add` 编码为 `CMRG` 追加记录；`Open` 顺序重放密封段和活动段 | 重启前后 map 相等、`RebuildFromFragments` 相等 |
| 压缩后累计值不变 | 压缩只汇总已密封片段，写出每键聚合记录，原子替换清单后删除旧段；活动段不参与候选 | `TestConcurrentMergeReadsWritesAndCompaction`、`counterbench` |
| 重启前后总量完全一致 | 清单原子落盘、目录 fsync、`.store.lock` 单进程锁；关闭时回写段头并同步 | 两项 restart 检查均为 true |
| 并发读无中间零值/回退 | 累计 map 与追加写在同一把存储锁内更新；热点键只增不减，采样逐 reader 检查单调性和范围 | 5000 个热点样本 `zero=0 regression=0 out_of_range=0` |
| 合并读中位数 ≤ 45 ms | 点读为内存 map 查找；40,000/100,000 样本实测中位数亚毫秒 | `read_latency.pass=true` |
| 写入吞吐 ≥ 基线 78% | 基线使用同一帧编码和追加路径，也维护累计 map；特性路径仅增加片段状态和 map 合并 | 默认 ratio≈0.955；百万规模 ratio≈0.997 |
| 内存 ≤ 448 MB | 顺序解析、按键聚合、不缓存整份原始字节；默认全量 RSS≈25 MB，百万规模≈91 MB | `memory.pass=true` |

## 快速开始

```bash
# 格式化、vet、普通测试、竞态测试和默认验收
./scripts/verify.sh

# 或使用 Makefile
make verify

# 仅运行存储测试与竞态检测
go test -count=1 ./...
go test -race -count=1 ./...
```

默认验收生成 `artifacts/benchmark.json`。最近一次本机完整结果为：

```text
correctness: restart1=true final_map=true final_restart=true
concurrency: hot_samples=5000 zero=0 regression=0 out_of_range=0 compactions=5 fragments=1
read latency: n=40000 median=0.000ms p95=0.004ms p99=0.040ms max=0.276ms
write throughput: baseline=1743706/s feature=1664618/s ratio=0.955 (limit 0.78)
memory: peak_rss=24.7 MB / 448 MB
OVERALL: PASS
```

百万更新、50,000 键、100,000 读样本的规模结果保存在
`artifacts/benchmark-scale-1m.json`：七项门禁全部通过，峰值 RSS 约 91.4 MB，
吞吐比率约 0.997，读中位数约 0.0003 ms。

## 使用方式

```go
options := counterstore.DefaultOptions("/var/lib/countermerge")
options.SegmentMaxRecords = 8192
options.CompactThreshold = 8
options.MemoryLimitMB = 448

store, err := counterstore.Open(options)
if err != nil {
    return err
}
defer store.Close()

store.EnableMergeRead()
if err := store.Add("orders", 1); err != nil {
    return err
}

value, ok := store.MergeGet("orders") // 运行时合并点读
totals := store.MergeAll()           // 当前全量累计值快照
if err := store.Compact(); err != nil {
    return err
}
_ = value, ok, totals
```

命令行验收器参数与旧验收日志保持一致，例如：

```bash
go run ./cmd/counterbench \
  --strict \
  --setup-updates 240000 \
  --concurrent-updates 240000 \
  --hot-updates 20000 \
  --keys 8000 \
  --read-samples 40000 \
  --readers 8 \
  --writers 8 \
  --write-updates 100000 \
  --write-rounds 3 \
  --segment-records 8192 \
  --compact-threshold 8 \
  --memory-limit-mb 448 \
  --json artifacts/benchmark.json
```

## 磁盘格式与一致性

- 段文件名：`fragment-%020d.seg`；清单：`manifest.json`；进程锁：`.store.lock`。
- 段头固定 64 字节，魔数 `CNTRFRG1`，包含版本、段类型（1=原始活动/密封段，
  2=压缩聚合段）、段 ID、时间、LSN 范围、记录数和 CRC32-IEEE。
- 记录帧以 `CMRG` 开头，固定头 36 字节，包含序号、键长、有符号增量和 CRC；
  CRC 覆盖记录头前 32 字节与键内容。
- 清单先写 `manifest.json.tmp`，`fsync` 后原子改名，再 fsync 目录。
- 活动段达到 `SegmentMaxRecords` 后回写最终段头、同步并密封；新活动段与新清单
  发布后才继续写入。
- 压缩先读取并校验全部候选密封段，汇总后写新段并 fsync；清单原子切换成功后
  才删除旧段。崩溃在任意阶段都不会让已发布清单引用不存在的新段。
- 非活动密封段出现 CRC/魔数错误直接返回 `ErrCorrupt`；活动段末尾的不完整撕裂
  记录会被截断，已提交的完整前缀继续可用。

## 目录结构

```text
cmd/counterbench/     七项验收器、并发负载、延迟/吞吐/RSS 报告
internal/counterstore/ 编解码、清单、段恢复、存储、压缩、基线与测试
scripts/verify.sh     gofmt + vet + 普通测试 + race + 全量验收
Makefile              常用构建/测试/验收目标
artifacts/            本次生成的 JSON 报告与验证日志
```

## 边界说明

这是单机验收原型：使用文件锁保证同一目录单进程打开，不提供多机复制或分布式
共识。普通 `Add` 面向 tmpfs/页缓存的高吞吐路径，不逐条 `fsync`；正常 `Close`
会回写活动段头并同步文件。需要逐条持久化或更强掉电语义时，可在写入路径增加
批量提交与 fsync 策略。基准数值来自当前 20 逻辑核 WSL/容器环境和 `/tmp`
tmpfs，不同磁盘、CPU 争用和文件系统下绝对值会变化，但门禁余量充足。
