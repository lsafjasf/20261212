# QVB1 量化向量块联合校验

零依赖 Rust 实现，用于在嵌入批次跨越截断、混合精度分组和损坏记录时，
同时校验尺度标记、行元素数与分组边界。合法行全部还原；任何不可信行在
输出中占一个零行，不发生跨行或跨组泄漏。

## 保障对应关系

| 要求 | 实现与验证 |
| --- | --- |
| 尺度标记、行元素数、分组边界联合校验 | `QGRP`/`SCAL`/`QROW`/`QGBN`/`QEND` 五类记录一起对账；行记录自身仍以长度、精度和 CRC 为可信来源 |
| 合法行还原率 100% | `fixture`、`sample`、`int4` 全部 `rows_recovered == rows_seen`；三个故障样本仍恢复 16/16 行 |
| 坏行进入结果为零 | `decode_bytes` 对 CRC 失败、元素数不匹配、精度非法、截断行无条件 `fill(0.0)` |
| 错误位置定位准确率 100% | 问题偏移指向具体字段：尺度标签 `52`、边界跨度 `60`、精度码 `240`、全局 CRC `880` |
| 批推理内存 ≤ 384 MB | 默认 33,554,432 元素工作负载峰值约 299 MiB；输出批次一次性写入且不复制行 |
| 反量化吞吐 ≥ 基线 78% | 分组级并行校验路径默认工作负载实测约基线的 1.2–1.4 倍 |

## 快速开始

```bash
cargo test
cargo run --release --bin qvb-cli -- check-fixtures artifacts
cargo run --release --bin qvb-cli -- validate artifacts/fixture.qvb
cargo run --release --bin qvb-bench -- --quick
cargo run --release --bin qvb-bench -- --output artifacts/bench-report.json
```

`qvb-cli validate` 输出机器可读 JSON；`--strict` 在存在任何问题时返回非零。
`--emit rows.f32` 会额外写出一份小端 f32 行批次，坏行为零。

```bash
cargo run --release --bin qvb-cli -- decode artifacts/fixture.qvb /tmp/fixture.f32
```

## 校验模型

`QVB1` 头为 32 字节：魔数、版本、头长度、组数、总行数、每行元素数、
混合精度标志和保留字。每个组依次包含：

- `QGRP`：组号、精度码（1=int8、2=int16、3=int4）、声明行数、每行元素数。
- `SCAL`：f32 尺度、u64 行区域跨度、保留字段。标签损坏时按固定 20 字节恢复。
- `QROW`：行号、元素数、精度码、载荷、记录 CRC32。
- `QGBN`：组号、行数、行区域跨度，用于和 `SCAL` 及实际行区域三方对账。
- `QEND`：总行数、组数、载荷字节数、全局 CRC32。

行载荷约定：int8 为有符号字节；int16 为有符号大端字；int4 为低半字节优先、
每个半字节按二进制补码扩展到 `-8..=7`。尺度为有限正数，非法尺度只会让该组
行进入零值，不影响其他组。

解析器始终按 `QROW` 自身声明的长度前进，因此一个错误边界的 `QGBN` 或
`SCAL` 跨度不会改变后续行位置。未知标签会扫描到下一个合法记录标签并计入
`resynchronizations`；截断行或缺失行会补齐为零行。

## JSON 报告

报告包含：

- `rows_seen`、`rows_recovered`、`rows_rejected`、`recovery_rate`
- `dequantized_rows`、`bad_rows_in_output`、`resynchronizations`
- 内部 `global_crc_ok`、`complete` 用于测试与完整性判断
- 每组 `offset`、`precision_code`、声明/实际行数、`issue_count`
- 每个问题的 `offset`、`kind`、`message`、`group_id`、`row_id`

问题类型包括 `scale_marker_invalid`、`scale_value_invalid`、
`invalid_precision`、`row_elements_mismatch`、`row_crc_mismatch`、
`boundary_span_mismatch`、`row_truncated`、`global_crc_mismatch` 等。

## 批处理路径

- `decode_into_parallel`：结构完全干净时按组并行校验/反量化，并并行分片计算
  全局 CRC；各组输出区间互不重叠。
- 任一分组元数据、边界或记录结构异常时返回 `None`，调用方使用
  `validate_bytes`/`decode_bytes` 的串行隔离路径，保证问题定位顺序稳定。
- `qvb-bench` 用同一输出缓冲区比较“仅反量化”基线、联合校验路径和 RSS 峰值，
  任一门槛失败返回非零。

## 测试覆盖

`tests/validation.rs` 覆盖：全部合法样本、三类故障精确偏移、CRC 坏行隔离、
NaN 尺度组隔离、行内截断补齐、并行结果与串行逐元素一致、并行故障回退。

可复现结果保存在 `artifacts/bench-report.json` 和
`artifacts/validation-report.json`。
