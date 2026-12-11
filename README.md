# subidx — 字幕时间码索引联合校验

`subidx` 是零依赖 Rust 实现。它把字幕时间码索引当作一个可损坏的二进制流：
每条记录必须同时通过记录框架、起止时间、文本引用和层号校验才会进入结果；
坏记录或截断记录不会污染相邻字幕，解析器会逐字节重同步到下一个记录标记。

## 验收对照

| 要求 | 实现 | 验证 |
| --- | --- | --- |
| 合法条目还原率 100% | 记录边界快路径 + 标记重同步；只拒绝检测到损坏的记录 | `healthy_entries_are_restored_exactly`、200 轮 `every_healthy_entry_survives_single_record_corruption` |
| 越界文本引用进入结果为零 | `offset + len <= header.text_len`，使用 64 位加法防溢出；不通过则不输出 | `out_of_bounds_text_reference_never_enters_result` |
| 错误位置定位准确率 100% | `ParseError.offset` 是拒绝记录首字节，`field_offset` 是具体字段偏移 | 截断、marker、guard、长度、区间、文本、层号、flags、sequence 测试 |
| 打开不超过 2 秒 | 流式分块扫描，不读取文本区 | 2,000,000 条实测约 `0.034–0.040 s` |
| 解析内存不超过 160 MB | 64 KiB 滚动缓冲；索引结果每条 24 字节 | 2,000,000 条约 `48.3 MiB`；5,000,000 条 `117.0 MiB` |
| 吞吐下降不超过 14% | 预期边界快路径、零拷贝记录校验、无乘法 guard | 2,000,000 条实测验证路径不低于未校验基线 |

## 格式 `STI1`

所有整数均为小端。文件由 48 字节头、连续索引记录和文本区组成。

### 文件头（48 字节）

| 偏移 | 宽度 | 字段 |
| ---: | ---: | --- |
| 0 | 4 | magic `STI1` |
| 4 | 1 | version，当前为 `1` |
| 5 | 1 | header_len，必须为 `48` |
| 6 | 1 | record_len，必须为 `36` |
| 7 | 1 | header flags，必须为 `0` |
| 8 | 4 | entry_count |
| 12 | 4 | index_len，记录区字节数 |
| 16 | 4 | text_offset，文本区绝对偏移 |
| 20 | 4 | text_len，文本区字节数 |
| 24 | 4 | duration_ms，媒体总时长 |
| 28 | 2 | max_layer |
| 30 | 2 | reserved，必须为 `0` |
| 32 | 8 | file_len |
| 40 | 4 | text_encoding：`0` UTF-8、`1` UTF-16LE、`2` UTF-16BE |
| 44 | 4 | header guard |

### 索引记录（36 字节）

| 偏移 | 宽度 | 字段 |
| ---: | ---: | --- |
| 0 | 4 | record magic `STIX` |
| 4 | 2 | record_len，必须为 `36` |
| 6 | 4 | sequence，严格递增 |
| 10 | 4 | start_ms |
| 14 | 4 | end_ms |
| 18 | 4 | text_offset，相对文本区 |
| 22 | 4 | text_len |
| 26 | 2 | layer，`1..=max_layer` |
| 28 | 2 | flags，已知位 `0x0001` forced、`0x0002` comment |
| 30 | 2 | reserved，必须为 `0` |
| 32 | 4 | record guard |

guard 是对记录前 32 字节的无乘法 64 位滚动混合；文件头 guard 同理覆盖前
44 字节。它用于捕获字段以外的单点损坏。

## 联合校验

每条记录在输出前必须同时满足：

1. 记录标记正确、`record_len == 36`、guard 匹配；
2. `start_ms < end_ms` 且 `end_ms <= duration_ms`；
3. 文本引用满足 `text_offset + text_len <= header.text_len`，且无 32 位溢出；
4. `1 <= layer <= max_layer`；
5. 已知 flags 之外的位为 0，reserved 为 0；
6. `sequence` 大于上一条已接受记录，避免重同步误收伪记录。

任一条件失败即拒绝整条记录，不进行部分输出。文本区本身不参与打开阶段的
内存映射或解码；只有通过边界校验的引用才可能出现在结果中。

## 重同步与错误定位

- 健康流走预期边界快路径：检查 36 字节记录头后直接前进。
- 标记缺失、长度不符、guard 或字段校验失败时，从当前字节开始扫描下一个
  `STIX`，因此后续健康记录仍会返回。
- 文件实际长度和声明的文本长度用于校正被删/被插入字节后漂移的文本区起点，
  避免把文本内容误报成尾部索引错误。
- `ParseError.offset` 为拒绝记录首字节；`field_offset` 指向具体字段。截断
  记录报告记录首字节及实际可读字节数。

## 使用

```rust
let index = subidx::Index::open("episode.sti")?;
for entry in &index.entries {
    println!("{}..{} layer {}", entry.start_ms, entry.end_ms, entry.layer);
}
for error in &index.errors {
    eprintln!(
        "record at {}, field at {}: {:?}",
        error.offset, error.field_offset, error.kind
    );
}
```

需要常数内存时可使用 `scan_reader` 的流式回调；`Index::open` 会把合法条目
收集到 `Vec<Entry>`（每条 24 字节）并保留错误列表。

## 测试与基准

```sh
cargo test
cargo run --release --bin bench -- 2000000
```

基准生成 2,000,000 条记录、68.7 MiB 索引区，比较未校验顺序读取与联合校验
路径，并检查 2 秒打开上限、14% 吞吐损失上限和 160 MiB 峰值内存上限。任一
指标超限则进程非零退出。

压力参数 `5000000` 实测打开 `0.081 s`、峰值 RSS `117.0 MiB`，仍满足全部
预算。
