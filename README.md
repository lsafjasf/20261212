# 20261212

Repository initialized for 20261212.

## asl1 — 音频采样循环表联合校验解析器

对帧数、循环起止点、声道掩码做**三重交叉校验**，截断尾与交叉声道
数据无法污染相邻采样；非法循环在播放端只输出零。

### 格式 (ASL1，小端)

- 文件头（16 字节）：`magic "ASL1"` | `u32 total_frames` |
  `u16 channels` | `u16 sample_rate` | `u32 nloops`
- 循环记录（每条 24 字节）：`u32 loop_id` | `u32 start_frame` |
  `u32 end_frame`（不含） | `u32 channel_mask` | `u32 play_count`
  （0 = 无限，播放时按一遍处理）| `u32 reserved`（必须为 0）
- 音频区：每个声道恰好 `total_frames` 个 `i16` 采样，按声道连续排列

### 三重联合校验

1. **帧数**：每个声道块必须恰好消费 `total_frames` 个采样；截断在
   首个缺失采样的确定偏移处报错，文件尾部多余字节报
   `FrameCountMismatch`，杜绝块间串扰；
2. **循环起止点**：`start < end <= total_frames`，与实际解码块长度
   交叉验证，越界循环报 `LoopOutOfBounds`；
3. **声道掩码**：非零且所有置位比特都对应已声明声道，否则报
   `BadChannelMask`，错误定位到记录内掩码字段的精确偏移。

严格加载（`parse_table`/`parse_reader`）任一校验失败即整体拒绝；
宽松加载（`parse_table_lenient`）保留结构完好的数据，由
`loop_errors` 逐条定位、`render_loops` 渲染：合法循环逐帧还原，
非法循环每个声道只输出零，掩码外声道保持 `None`（零跨声道泄漏）。

### 指标

- 合法循环片段逐帧还原率 100%（`healthy_loops_fully_restored_frame_by_frame`）
- 越界循环播放结果为零（`out_of_bounds_loops_render_zero_and_never_pollute`）
- 错误声道掩码定位准确率 100%，偏移确定性可复现
  （`bad_channel_masks_are_pinpointed_at_100_percent`）
- 截断尾/帧数篡改不跨声道（`truncated_tail_and_frame_count_cannot_cross_channels`）
- 加载 ≤ 2 s、峰值 RSS ≤ 192 MiB（流式分块；154 MiB 输入实测
  约 0.11 s、157 MiB）
- 校验相对无校验基线吞吐下降 ≤ 10%（best-of-5 墙钟，实测约 1%）

### 运行

```sh
cargo test                                  # 正确性指标
cargo run --release --bin bench -- generate [帧数] [声道数] [循环数]
cargo run --release --bin bench -- measure  [帧数] [声道数] [循环数]
                                            # 性能/内存指标，超标即非零退出
```
