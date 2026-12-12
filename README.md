# tucl — TUC1 标签联合体类型闭包校验

`tucl` 是一个零第三方依赖的 Rust 工具，为 `TUC1` 标签联合体增加输出前的
类型闭包校验。它把三类问题在生成结果之前分类并定位：

- `unknown_tag`：记录中的标签不在联合类型声明中，检测点是标签 u16 的绝对偏移。
- `recursive_alias`：别名声明形成无法落到具体类型的环，例如 `AliasA -> AliasB -> AliasA`；
  这是 schema 级错误，先于记录解析报告。
- `missing_payload`：已知标签要求载荷，但 presence 标记为 `0`；检测点是 presence
  字节，路径精确到 `$[tag=3].payload`，嵌套场景继续给出 `$.tag` 或内层 payload 路径。

递归联合引用（例如 `Add.payload: Expr`）是合法递归类型，不会被误判为递归别名；
只有 `alias -> alias` 环才产生 `recursive_alias`。

## 快速开始

```bash
./scripts/verify.sh

# 或分步执行
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
cargo build --release

./target/release/tucl verify --in artifacts/sample.tuc --json
./target/release/tucl verify --in artifacts/corrupt.tuc --json > artifacts/verify.json
./target/release/tucl gen --out /tmp/good.tuc --records 20000
./target/release/tucl restore --in artifacts/sample.tuc --out artifacts/restored.jsonl
./target/release/tucl accuracy --out artifacts/accuracy.json
./target/release/tucl bench --records 1000000 --repeats 5 --out artifacts/benchmark.json
```

`verify` 对全部合法容器返回退出码 `0`；发现已分类记录错误时返回 `2`；
文件不可读或容器头损坏返回 `3`。`--json` 输出包含
`ok/root_type/declared/records_seen/accepted/rejected/errors`。

## TUC1/TUR1 线格式

所有整数均为小端：

```text
TUC1 container header（固定 48 字节）
  magic                 [4]  = "TUC1"
  version               u8   = 1
  schema_offset         u16  = 48
  reserved/alignment   u16  = 128 at offset 10
  schema_len            u32  = 83
  schema_crc32          u32  = CRC32(schema section)
  record_count          u32
  file_size             u64
  reserved              16 bytes

schema section（83 字节，CRC32 已校验）
  Expr union id = 0
    tag 1 Nil    ：无载荷，线格式保留 presence=0
    tag 2 Lit    ：presence=1 + i64
    tag 3 Add    ：presence=1 + 嵌套 Expr
    tag 4 Label  ：presence=1 + u32 长度 + UTF-8 字符串（Id 别名到 String）
    tag 5 Owner ：presence=1 + u64
    tag 6 Blob   ：presence=1 + u32 长度 + 字节
    tag 7 Flag   ：presence=1 + bool

TUR1 record frame（重复 record_count 次，长度链必须恰好到文件尾）
  magic        [4] = "TUR1"
  payload_len  u32
  payload_crc32 u32
  payload      payload_len bytes
```

帧 CRC 覆盖 payload；schema CRC 覆盖整个 83 字节类型表。校验器还检查帧边界、
长度溢出、截断、UTF-8、载荷尾部字节和递归深度。

## 失败封闭与还原

- `verify_bytes` 在合法热路径上不分配对象或 JSON 路径；仅在发现故障时构造诊断。
- 任一记录存在诊断时，该记录计入 `rejected`，不会进入 `accepted`。
- `restore` 先完整解码到对象模型；任一记录失败即返回错误，不会写出半成品 JSONL。
- `src/value.rs` 的编解码与 `src/validator.rs` 的校验使用同一套标签和宽度规则；
  集成测试用生成容器做 20,000 条逐对象往返，并在本地存在任务产物时额外回归
  `artifacts/sample.tuc` 与 `artifacts/corrupt.tuc`。

## 实测门禁

`scripts/verify.sh` 在当前 Ubuntu 26.04 / Rust 1.100 release 环境完成以下检查：

| 要求 | 结果 |
| --- | --- |
| 合法对象还原率 | 4101/4101 accuracy 语料与 20,000/20,000 样本均为 100% |
| 错误载荷进入结果 | 0 |
| 错误定位准确率 | 5/5 个注入分类用例的 code、offset、path 全部匹配 |
| 提供的损坏语料 | 20,000 帧中拒绝 156 条：78 `unknown_tag`、78 `missing_payload` |
| 首个黄金错误 | `unknown_tag @1078`，`record_offset=1066`，`record_index=42`，`$.tag` |
| 百万记录吞吐 | 约 52.0M records/s（best 约 19.2 ms，22,841,393 bytes） |
| 吞吐回退限制 | 相对对象解码基线比值约 1.13；脚本门禁要求 drop ≤ 15% |
| 临时内存 | benchmark 进程 `VmHWM` 约 45.7 MiB；CLI 单文件校验约 24.6 MiB，上限 128 MiB |
| 静态质量 | `cargo fmt --check`、`cargo clippy --all-targets -D warnings`、7 个集成测试通过 |

数值由 `scripts/verify.sh` 重新写入 `artifacts/accuracy.json` 与
`artifacts/benchmark.json`；不同机器的绝对耗时会变化，但脚本会重新执行门禁断言。

## 目录

- `src/schema.rs`：闭包图、别名环检测和 `Expr` 演示 schema。
- `src/validator.rs`：零分配热路径递归校验与精确故障位置。
- `src/codec.rs`：TUC1 头、TUR1 帧链、报告汇总和还原入口。
- `src/value.rs`：可还原对象模型、线编码和 JSONL。
- `src/generate.rs`：确定性合法容器与自定义故障载荷构造。
- `src/accuracy.rs`：4101 条合法语料和五类故障的准确率自评。
- `src/bench.rs`：百万记录吞吐、基线比值和峰值 RSS。
- `tests/closure_validation.rs`：闭包、环、偏移、路径、往返和黄金产物测试。
- `scripts/verify.sh`：格式化、Clippy、测试、构建、产物再生和门禁断言。
