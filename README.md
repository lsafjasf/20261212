# tailreplica

只读端 WAL 尾扫描与幂等副本。主写入持续追加时，扫描器只发布包含完整
`COMMIT` 的事务；副本先验证连续前缀，再原样复制已提交字节。

## 快速开始

```bash
make test
make build

# 写入 5 个事务，每个 4 条记录
./bin/tailreplica write --dir primary --txns 5 --records 4 --payload-bytes 256

# 单次读取完整前缀
./bin/tailreplica scan --file primary/wal.log --summary

# 持续尾扫；5ms 轮询，2s 无新提交后退出
./bin/tailreplica follow --file primary/wal.log --interval 5ms --idle-timeout 2s

# 冷追赶；可重复执行，检查点之后的字节不会重复应用
./bin/tailreplica replicate \
  --source primary/wal.log \
  --replica-dir replica \
  --batch-bytes 8388608

# 完整契约验收
./bin/tailreplica acceptance --quick --workdir .acceptance-quick
```

## 存储格式

每帧头固定 44 字节，小端编码：

| 偏移 | 长度 | 字段 |
|---:|---:|---|
| 0 | 4 | magic `TLR1` |
| 4 | 1 | version |
| 5 | 1 | type: BEGIN=1, DATA=2, COMMIT=3 |
| 6 | 1 | flags |
| 7 | 1 | header size = 44 |
| 8 | 8 | LSN |
| 16 | 8 | transaction ID |
| 24 | 4 | record index |
| 28 | 4 | payload length |
| 32 | 8 | commit Unix nanoseconds |
| 40 | 4 | CRC32-IEEE of header[0:40] + payload |

事务由一个 `BEGIN`、一个或多个 `DATA`、一个 `COMMIT` 组成。所有帧的 LSN
连续递增，事务 ID 连续递增。扫描器在读到统计与事务都匹配的 `COMMIT`
之前不会暴露事务。

## 一致性模型

- 尾扫描每次先固定文件快照长度，再读取该长度；短头、短载荷和未提交事务
  都视为可重试尾部，不会形成半事务。
- 副本只有在扫描到 `COMMIT` 后才更新可复制边界。未提交尾字节不写入
  `replica.log`。
- 复制成功后以临时文件加 rename 原子更新 `checkpoint.json`。若写入后、
  检查点前崩溃，重启会把副本截断到旧检查点并重放同一区间。
- 重启复制从检查点字节偏移开始，重复应用为零、重复 LSN 为零。
- 副本对源文件执行全帧 CRC、LSN、事务 ID 和记录序号校验；源前缀与副本
  字节保持完全一致。

## 追赶吞吐

副本先在有界窗口内完成校验，再通过 `copy_file_range`/`sendfile` 快路径
复制连续已提交字节区间；不支持零拷贝的文件系统自动回退到有界读写。
默认批量窗口为 8 MiB，事务过大时窗口最多增长到 64 MiB，因此内存不随日志
总长度增长。

`acceptance --quick` 在真实子进程中执行：

- 900 个事务的并发尾扫，检查完整前缀、半事务、重复 LSN 和尾延迟。
- 50,000 个事务的冷追赶，3 组“前缀扫描 + 冷副本”取中位数，检查 70% 吞吐比。
- 副本重启幂等、源/副本逐字节一致，以及子进程 `VmHWM <= 384 MiB`。

当前验收结果见 `artifacts/acceptance-quick.json`。
