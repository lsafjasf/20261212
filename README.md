# muxchan — 二进制多路复用通道表

零依赖 Rust 解码器。每个表项是一条带通道路由元数据的消息；同一通道号
始终归入同一个 `Channel`，终止后的同号消息被隔离，坏行不会污染相邻消息。

## 验收对照

| 要求 | 实现 | 验证 |
| --- | --- | --- |
| 合法通道表还原率 100% | 所有字段进入联合校验，合法行按原顺序输出，载荷零拷贝 | `healthy_table_restores_exactly`、200 轮随机表 `randomized_healthy_tables_round_trip` |
| 错误通道隔离率 100% | 行头/长度/绑定码/通道号/优先级/终止状态/序列逐项拒绝，仅丢弃坏行 | `every_bad_channel_row_is_isolated_without_losing_health`（12 类损坏） |
| 重复编号不串通道 | `channel_id` 是唯一路由键，重复编号复用同一 `Channel`；终止后同号消息拒绝 | `repeated_channel_number_never_aliases_another_channel`、`message_after_termination_is_rejected_but_other_channels_continue` |
| 相邻消息污染为零 | 行尾绑定码绑定长度与序号；边界失败后从下一个 `MXR1` 重同步 | `fake_marker_inside_payload_does_not_steal_following_messages`、截断/越界长度测试 |
| 解码吞吐下降 ≤ 10% | 热路径无多余分配、固定字段无边界检查、单次线性扫描 | `cargo run --release --bin muxbench`，目标 `checked/baseline >= 0.90` |
| 内存 ≤ 128 MB | 载荷借用输入缓冲区；消息和错误数量有硬上限 | 44.8 MB 输入实测 `VmHWM` 约 83.5 MiB |

## 使用

```rust
use muxchan::{ChannelState, Row, decode, encode};

let rows = [
    Row { channel_id: 7, priority: 1, state: ChannelState::Open, payload: b"one" },
    Row { channel_id: 9, priority: 2, state: ChannelState::Open, payload: b"other" },
    Row { channel_id: 7, priority: 1, state: ChannelState::Terminated, payload: b"two" },
];
let table = encode(9, &rows).unwrap();
let decoded = decode(&table).unwrap();

assert!(decoded.errors.is_empty());
assert_eq!(decoded.channels[0].id, 7);
assert_eq!(decoded.channels[0].messages, vec![0, 2]);
assert_eq!(decoded.messages[2].payload, b"two");
```

大表可使用 `Encoder` 流式追加，避免先构造 `Row` 数组：

```rust
use muxchan::{ChannelState, Encoder, Row};

let mut encoder = Encoder::with_capacity(64, 1 << 20).unwrap();
encoder.push(Row {
    channel_id: 4,
    priority: 3,
    state: ChannelState::Open,
    payload: b"payload",
}).unwrap();
let wire = encoder.finish();
```

## 解码语义

- 通道号 `1..=channel_limit`，`0` 或越界值直接隔离。
- 优先级 `0..=7`，终止状态只允许 `Open` 和 `Terminated`。
- 全局序号必须严格递增；坏行不推进序号，因此后续健康行仍可恢复。
- 同一通道号重复出现是正常多路复用；它只会追加到已有通道，不会新建别名通道。
- 终止行可以正常输出；之后同号消息被拒绝，其他通道不受影响。
- 行数超过头部声明、文件长度不符、尾部截断都会报告错误，已完成的健康行保留。

完整线格式与校验公式见 [`docs/FORMAT.md`](docs/FORMAT.md)。

## 验证命令

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo run --release --bin muxbench
```

基准的 `baseline` 使用相同输入、相同完整消息输出结构，并执行相同的行头绑定码与
行尾边界校验；区别仅是跳过语义准入和错误恢复。因此比值反映新增的通道校验成本。
