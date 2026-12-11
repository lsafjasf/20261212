# 对象快照清单校验器

这个仓库提供一个无第三方依赖的流式校验器，用来核对对象快照清单和实际
对象目录。它支持：

- 多条清单记录使用相同指纹（内容去重），每条记录独立校验。
- 缺失对象，报告清单中的零基序号、路径、指纹和期望长度。
- 错误长度，报告期望长度和实际长度。
- 同长度内容替换，报告期望指纹和实际指纹。
- JSON 对象数组或 JSONL 清单，大清单不会整体载入内存。

## 清单格式

推荐使用带版本号的对象清单：

```json
{
  "version": 1,
  "objects": [
    {
      "path": "data/report.bin",
      "fingerprint": "sha256:2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae",
      "length": 13
    },
    {
      "path": "data/report-copy.bin",
      "fingerprint": "sha256:2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae",
      "length": 13
    }
  ]
}
```

顶层也可以是裸数组。字段 `entries` 可作为 `objects` 的别名；扩展名为
`.jsonl` 或 `.ndjson` 时按每行一个对象读取。`path` 必须位于
`--objects` 目录内；绝对路径和包含 `..` 的路径会被标记为 `unsafe_path`。
指纹格式为 `<algorithm>:<hex>`；省略算法时默认为 `sha256`。

## 使用

```bash
python3 -m snapshot_manifest verify manifest.json --objects /snapshot/root
python3 -m snapshot_manifest verify manifest.json --objects /snapshot/root --json
python3 -m snapshot_manifest verify manifest.json --objects /snapshot/root \
  --report reports/verification.json
```

退出码：

- `0`：所有记录均为 `ok`。
- `1`：存在缺失、长度错误、内容替换或其他异常。
- `2`：清单/参数错误，或报告无法写入。

`--json` 输出完整 JSON；`--report` 将完整 JSON 写入文件并同时打印文本
摘要。报告中的 `summary.match_rate` 是完整匹配记录数除以总记录数，
`summary.classified_rate` 是成功得到对象结论的记录比例。

异常示例：

```json
{
  "index": 4,
  "kind": "replaced",
  "path": "data/report.bin",
  "fingerprint": "sha256:expected...",
  "expected_length": 13,
  "actual_length": 13,
  "actual_fingerprint": "sha256:actual..."
}
```

## 设计与资源边界

- 清单按增量 JSON 解析，默认缓冲区边界为 1 MiB；不会用
  `json.load` 一次性载入整个文件。
- 只有长度一致的对象才读取内容计算指纹；长度错误直接定位，减少无效 I/O。
- 不保存全量指纹索引，因此数千万条重复指纹不会造成随记录数增长的内存占用。
- CLI 将异常明细写入 8 MiB 后自动落盘的临时文件，再流式组合 JSON 报告。
- 每个对象使用固定 1 MiB 读取缓冲计算哈希。

本机 100,000 条清单基准（其中 99,700 个对象、100 条缺失、100 条长度错误、
100 条同长度替换，且正常对象均为重复指纹）：

```text
mode=cli  elapsed≈1.2s  throughput≈85,000 entries/s  peak_rss≈28.8 MB
```

即低于 5 秒和 256 MB 的验收边界。可复现运行：

```bash
python3 benchmarks/benchmark.py --entries 100000 --mode cli
```

## 测试

```bash
python3 -m unittest discover -v
python3 -m compileall -q snapshot_manifest tests benchmarks
```

测试覆盖分块边界解析、重复指纹、缺失定位、长度错误、同长度内容替换、
非法清单记录、路径越界、回调式有界内存模式，以及 30,000 个对象的
5 秒性能门槛。
