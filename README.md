# 内存映射文件服务

面向“持续提交、映射读取、后台清页策略运行中变化”场景的 Linux 内存映射文件服务。核心目标是让读者始终拿到一个完整提交代，且读者不因刷盘批量变化而观察到撕裂或代际回退。

## 保证与实现

- **完整提交代**：数据文件按 4 个槽位复用。写者把新代写入非当前槽位，内容、长度和校验和全部就绪后，才用一次 release store 发布 `published_generation`。
- **零撕裂**：读者在每槽位读写门闩内固定槽位，并再次校验发布代与槽位 incarnation；快照存活期间通过原子 pin 阻止写者复用该槽位。
- **零可见回退**：发布代只单调递增；同一 `Reader` 拒绝小于已见代际的快照。
- **运行中切换清页批量**：`set_clean_batch_pages` 原子更新后台 `msync` 每轮最多处理的页数，切换不触碰发布路径。
- **脏页硬上限**：写者按去重后的脏页区间预留容量，超过预算时等待清页；默认上限为 384 MiB。
- **清页与写入不交错**：脏页锁覆盖“预留 + 写入 + 发布”，后台只在该锁内 `msync`，避免页面在写入与清理之间失去记账。

## 快速使用

```rust
use mmap_file_service::{MappedStore, StoreConfig};

let store = MappedStore::open(
    StoreConfig::new("/tmp/service.dat")
        .bank_size(96 * 1024 * 1024)
        .dirty_limit_bytes(384 * 1024 * 1024)
        .clean_batch_pages(256),
)?;

let mut reader = store.reader();
let generation = store.commit(b"complete immutable generation")?;

let snapshot = reader.latest()?;
assert!(snapshot.generation() >= generation);
assert!(snapshot.verify_checksum());

// Runtime policy change: affects only the cleaner's next batches.
store.set_clean_batch_pages(16)?;
```

默认配置：

| 配置 | 默认值 |
| --- | --- |
| 槽位数 | 4 |
| 单槽大小 | 96 MiB |
| 数据文件 | 384 MiB + 64 KiB 元数据 |
| 脏页上限 | 384 MiB |
| 清页批量 | 256 页（1 MiB） |
| 单代最大负载 | 96 MiB - 4 KiB |

写者 API 串行化提交；不同 `Reader` 可并发读取。读者持有 `Snapshot` 期间，对应槽位不会被覆盖。
`dirty_limit_bytes` 只能下调，配置超过 384 MiB 会直接返回 `InvalidConfig`。

## 验证

```bash
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
cargo run --release --bin mmap-stress
```

`mmap-stress` 先跑固定 128 页批量的基线，再跑 1 页与 256 页批量每 2 ms 交替切换的交错负载。默认参数为 3 个映射读者、64 KiB 提交、384 MiB 脏页上限和 3 秒运行时间。输出中的判定项：

- `torn == 0`：所有字节和校验和均属于同一提交代。
- `rollback == 0`：每个读者的代际单调不减。
- `reader_p99_ms <= 70`：映射读取、校验与快照固定总耗时的 p99。
- `throughput_ratio >= 0.75`：交错场景写入吞吐相对基线的比例。
- `max_dirty_bytes <= dirty_limit_bytes <= 402653184`：峰值脏页不超过 384 MiB。

当前主机上的代表性结果（release 构建）：

```text
baseline:    commits=249403  bytes/s=5435161017  p99=0.019ms  dirty=272KiB
interleaved: commits=228461  bytes/s=4974396317  p99=0.019ms  dirty=272KiB
throughput_ratio=0.9152  passed=true
```

可用较小脏页预算强制触发背压并观察上限，例如：

```bash
cargo run --release --bin mmap-stress -- \
  --payload 262144 --dirty-mib 1 --readers 4 --batch-min 1 --batch-max 1024
```

## 文件布局

```text
offset 0                  StoreHeader（magic/version/槽位数/槽大小/发布代）
offset 64 KiB             bank 0: BankHeader + payload
offset 64 KiB + bank      bank 1: BankHeader + payload
...                       最多 64 个 bank
```

每个 bank 头记录代际、负载长度和 64 位校验和。发布代所在位置按 `AtomicU64` 访问，其余元数据由槽位门闩和 pin 协议保护。

## 约束

- 当前实现面向 Linux（直接使用 `mmap`、`msync` 和 `munmap`）。
- 单进程内单写者串行提交；跨进程并发写不在当前保障范围内。
- 槽位复用采用写者背压：若读者长期持有快照，写者在用尽其他槽位后会等待，而不会覆盖旧快照。
- `msync(MS_SYNC)` 保证清理返回时页面已刷盘；运行期记账以页为单位，并按去重区间计算。
