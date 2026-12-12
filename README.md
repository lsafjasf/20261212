# LSM 高基数短前缀空间回收

这是一个无第三方依赖的 Go LSM 原型，针对大量短键、低平均键长、高前缀基数的持续写入场景，
自动切换为专用的前缀范围回收模式。模式开启后，压缩会按前缀边界合并全量层级，丢弃旧版本和
可安全删除的墓碑，并把活跃数据重新切成有界数量的 SST。

## 验收结果

本机 `make verify`（24,000 键、256 B 值、连续 10 轮压缩）：

| 指标 | 实测 | 门禁 |
| --- | ---: | ---: |
| 全量查询差异 | 0 | 0 |
| 十轮后空间放大 | 1.078x | <= 1.4x |
| 写延迟 p99（含每 20 写一次压缩） | 43.027 ms | <= 135 ms |
| 压缩吞吐 / 普通模式 | 0.924 | >= 0.75 |
| 临时空间峰值 / 活跃数据 | 9.74% | <= 12% |
| 文件数峰值 | 17 | <= 17 |

完整结果见 [`docs/benchmark.json`](docs/benchmark.json)。这些数字用于验证机制和回归门禁，
不代表其他机器或真实块设备上的生产延迟。

同一负载下普通模式的 SST 峰值为 61，专用模式为 17，说明文件数收敛来自回收调度而非读取过滤。

## 快速运行

```bash
# 单元测试、语义测试和十轮压缩验收
make test

# 完整双模式基准，结果写入 docs/benchmark.json
make verify

# 缩短验收，约 1-2 秒
go run ./cmd/lsmbench -keys 6000 -rounds 5
```

## 核心机制

- **自动模式识别**：按 `PrefixBytes`（默认 2）统计不同前缀数。前缀数达到
  `HighCardinalityPrefixes`（默认 1024）且平均键长不超过 `ShortKeyBytes`（默认 32）时，
  `ModeAuto` 开启 `PrefixReclaim`。
- **专用回收**：普通模式按层做局部的 L0/L1 合并；前缀回收模式在一次压缩中合并所有层级，
  保留每个用户键的最大序列号，删除旧版本，并在没有更深层数据时直接丢弃墓碑。
- **前缀边界切分**：输出 SST 在达到目标大小的 90% 后遇到新前缀即结束，减少同一前缀跨文件
  残留，便于整段前缀回收。
- **文件数上界**：压缩触发线为 `MaxFiles`，输出文件数按活跃数据量和配置自适应，基准峰值控制在
  `MaxFiles + 1`。
- **临时空间硬预算**：压缩输出先写 `.tmp`，预算为活跃逻辑数据的 12%；每写完一个输出文件立即
  rename，峰值只计算当前未发布的分片。
- **查询一致性**：读路径按 `(key, seq)` 归并 memtable、SST 和各层文件，相同键只取最大序列号；
  测试在每轮压缩后对全量数据与参考 map 逐值比较。

## API

```go
opts := lsm.DefaultOptions(dir)
opts.Mode = lsm.ModeAuto // 或 ModeNormal / ModePrefixReclaim
engine, err := lsm.Open(opts)
if err != nil {
    return err
}
defer engine.Close()

if err := engine.Put([]byte("prefix-key-1"), []byte("value")); err != nil {
    return err
}
value, found, err := engine.Get([]byte("prefix-key-1"))
_, _ = value, found

_, err = engine.CompactOnce()
stats := engine.Stats()
fmt.Printf("files=%d space_amp=%.3f temp=%.2f%%\n",
    stats.Files, stats.SpaceAmplification, stats.TempPeakRatio*100)
```

`Put`、`Delete`、`Get`、`Scan` 可并发调用；后台压缩不是本原型的必需项，
`CompactOnce` 提供确定性的压缩轮次，`ForceCompact` 强制执行一次全量前缀回收。

## 目录

```text
internal/lsm/           WAL、memtable、SST、LSM 查询与压缩
cmd/lsmbench/           普通/前缀回收双模式验收器
docs/DESIGN.md          不变量、空间预算和指标定义
docs/benchmark.json     最近一次完整基准结果
```

## 边界

- 这是单机验收原型，未实现 Bloom filter、块缓存、后台调度器或分布式 MANIFEST。
- WAL 支持完整记录 CRC 校验和撕裂尾忽略；SST 先写临时文件再原子改名。
- 每次 `Put` 默认只追加 WAL 不 `fsync`；需要逐写持久化时设置 `SyncWrites=true`。
- 临时空间的 12% 比例从活跃数据达到 1 MiB 后纳入稳态统计；极小的首次 memtable 刷盘
  允许一个 SST 的物理下限，避免因单文件头开销产生无意义的拒绝。
