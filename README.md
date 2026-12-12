# Suffix Lookup Table — 局部验证后缀查找表

纯 Python 标准库实现的紧凑后缀查找表。它在健康后缀查询上保持与全量暴力参考一致，并为
**重复后缀、越界排名、缺失终止标记**提供只扫描查询区间的局部验证；发现受损区间时，
该区间查询结果强制为零，同时给出精确到 rank / 文件字节偏移的损坏位置。

## 验收契约

| 要求 | 实现与验证 |
| --- | --- |
| 健康后缀查询与全量参考一致 | 40 组 SA 暴力对照、100 组随机语料 × 23 个模式的区间对照；百万级表再用 `bytes.find` 独立核对 39 个模式 |
| 错误区间进入结果为零 | 120 个中型注入案例 + 9 个百万级案例；局部 rank 区间查询和空模式全区间查询均返回 `starts=()` |
| 损坏位置定位准确率 100% | 每个案例断言 `kind` 与文件偏移完全匹配；`acceptance.json` 记录 129/129 |
| 加载不超过 4 秒 | 基准在独立 Python 子进程中只计时 `SuffixLookupTable.load()`；百万位置约 0.01 s |
| 索引内存增量 ≤10%，总上限 320 MB | 基线为 `SA + Rank` 紧凑数组；新增段表/终止标记约 0.22%；加载后峰值 RSS 约数十 MiB |

运行完整验收：

```sh
make test
python3 acceptance.py --size 1000000 --queries 64
# 或：make acceptance SIZE=1000000 QUERIES=64
```

验收结果写入 `reports/acceptance.json`，进程在任一阈值或一致性检查失败时返回非零。

## 目录结构

- `suffix_table/sais.py`：确定性前缀倍增后缀数组与逆排名构造，32/64 位紧凑 `array`。
- `suffix_table/format.py`：二进制常量、头部结构、`Corruption`、`QueryResult` 等模型。
- `suffix_table/table.py`：`SuffixLookupTable` 的构建、保存、加载、前缀二分、局部验证和查询隔离。
- `suffix_table/reference.py`：暴力 SA/区间参考、确定性语料、随机模式和三类文件级损坏注入器。
- `benchmarks/run_benchmark.py`：构建/保存/加载/查询基准，支持独立 `load` 子进程指标。
- `tests/test_suffix_table.py`：15 个测试方法，内含数百个参数化损坏与随机一致性子用例。
- `acceptance.py`：端到端验收器，生成 `reports/acceptance.json`。

## 二进制索引格式（小端）

文件由 96 字节头部、语料字节、对齐后的 `SA`、`Rank`、分块终止标记和段表组成：

```text
Header (96 B, magic="SLT1", version=1, header_crc32)
Corpus bytes (text_len)
Padding to 8-byte SA offset
SA[rank] -> text position, width = 4 for n <= 2^32-1, otherwise 8
Rank[position] -> rank, same width
For each rank block (default 2048 ranks):
    TERM_MAGIC = b"TRM1" (4 B) + block SA CRC32 (4 B)
Segment table records (28 B each):
    start_rank u64, end_rank u64, term_offset u64, block_crc32 u32
```

头部包含各区域绝对偏移和头部 CRC；加载器会校验 magic、版本、头部 CRC、长度和数组读取完整性。
语义损坏不会导致加载器直接崩溃，而是被保留为可验证的损坏表，便于定位和隔离。

## 三种局部验证模式

所有验证都接受 `[lo, hi)` rank 区间，只遍历该区间和与区间相交的段元数据，不扫描全表。

1. `duplicate_suffix`：注入器把某个 SA 槽复制为相邻槽的位置。验证器检查排列交叉不变量
   `Rank[SA[r]] == r`；失败时报告受损 rank、该 SA 槽的文件偏移、期望值和实际逆排名。
2. `out_of_bounds_rank`：SA 槽被写成 `>= n` 的非法位置。验证器报告 rank、SA 文件偏移和
   非法值；二分比较器把越界槽视为大于任何查询前缀的哨兵，避免 `IndexError`。
3. `missing_terminator`：某个 rank 块的 `TRM1` 终止标记被清零。验证器通过段表中的
   `term_offset` 读取标记，报告精确标记字节偏移及对应 `[start, end)` rank 段。

`lookup_interval(pattern, validate=True)` 先用前缀二分得到模式对应的 rank 区间，再验证该区间。
若发现损坏，返回 `QueryResult(starts=(), corruptions=...)`；若损坏位于查询区间之外，则查询
路径不会被其他区间的损坏影响。需要直接检查已知错误段时使用 `query_rank_interval(lo, hi)`。

## Python API

```python
from suffix_table import SuffixLookupTable, reference_interval, inject_corruption

text = b"abracadabra abracadabra suffix table"
table = SuffixLookupTable.build(text, block_size=64)
result = table.lookup_interval(b"abra")
print(result.lo, result.hi, result.starts)

table.save("reports/example.slt")
loaded = SuffixLookupTable.load("reports/example.slt")

case = inject_corruption("reports/example.slt", "duplicate_suffix", seed=1)
damaged = SuffixLookupTable.load("reports/example.slt")
report = damaged.validate_interval(case.rank, case.rank + 1)
print(report.corruptions[0].kind, report.corruptions[0].offset)
print(damaged.query_rank_interval(case.rank, case.rank + 1).starts)
```

参考实现只用于测试和验收：`reference_interval(text, pattern)` 先构造暴力后缀数组，再做前缀
二分并按 SA 顺序返回起点；它不是生产查询路径。

## 性能与内存口径

基准脚本区分一次性构建和持久化加载：

```sh
# 构建、保存并在当前进程跑查询
PYTHONPATH=. python3 benchmarks/run_benchmark.py --size 1000000 --queries 200 \
  --table reports/suffix-table-1000000.slt --json-out reports/benchmark-1000000.json

# 只测量加载路径（验收器会自动用子进程执行该阶段）
PYTHONPATH=. python3 benchmarks/run_benchmark.py --phase load \
  --table reports/suffix-table-1000000.slt --queries 64
```

百万位置、小端 32 位 SA/Rank 的固有索引为 `2 × 1,000,000 × 4 = 8,000,000` 字节；
新增头部、块标记和段表为 17,700 字节，相对基线约 `0.22%`，低于 10% 增量预算。
加载阶段使用 `array.frombytes` 顺序读入，不构造 Python 整数列表；RSS 由
`resource.getrusage(RUSAGE_SELF).ru_maxrss` 在加载完成后采样。完整查询会物化命中起点元组，
因此基准同时记录查询后的峰值，但验收上限判定使用加载后索引进程 RSS。

本次容器（20 核、15 GiB 内存、Python 3.14、gcc 环境）默认验收的代表性结果：

| 指标 | 实测 | 阈值 |
| --- | --- | --- |
| 1,000,000 位置 `load()` 计时 | 0.0091 s（含解释器启动的整进程约 0.03 s） | ≤ 4 s |
| 加载后进程峰值 RSS | 29.7 MiB | ≤ 320 MiB |
| 64 次查询后进程峰值 RSS | 81.0 MiB | ≤ 320 MiB |
| 离线 SA/Rank 构建 | 约 6.6 s（一次性构建，不计入加载契约） | — |
| 验证元数据 / SA+Rank 基线 | 0.2213% | ≤ 10% |
| 健康一致性 / 定位准确率 / 错误区间零结果 | 100% / 100% / 100% | 100% |
| 损坏验收案例 | 120 个中型 + 9 个百万级，共 129 个 | 全部通过 |

精确数值以当次生成的 `reports/acceptance.json` 和 `reports/benchmark-load-1000000.json` 为准。

## 测试与验收

```sh
python3 -m unittest discover -s tests -v
python3 acceptance.py
```

验收器执行：

- 子进程运行全部 `unittest`；
- 100 组随机语料的 SA 与 2,300 次模式区间对照；
- 百万级表的排列、逆排名和 39 个模式的独立 `bytes.find` 核对；
- 120 个中型 + 9 个百万级文件损坏案例，覆盖三种模式；
- 独立子进程加载百万级索引并检查 4 秒、320 MiB、10% 元数据开销。

生成文件 `reports/acceptance.json` 是机器可读证据；`make clean` 会删除缓存、生成索引和该报告。

## 实现边界

- 当前实现仅依赖 Python 3 标准库，适合作为可审计的局部验证参考实现；超大语料可将
  `width=8` 用于超过 `2^32-1` 个位置。
- 前缀查询按字节比较，支持任意 bytes 模式；生成器和测试语料使用可打印 ASCII 以保证可读。
- 局部验证不修复损坏表，而是精确定位并隔离相交区间；健康区间继续按已加载索引查询。
- 生产环境若需要十亿级以上离线构建吞吐，可将 `suffix_table/sais.py` 的倍增排序替换为
  SA-IS/计数排序，而二进制格式、验证器和验收契约保持不变。

Repository initialized for 20261212.
