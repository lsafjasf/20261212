# TMIB 三角形网格索引缓冲区验证器

对三角形网格索引缓冲区（Triangle Mesh Index Buffer, `.tmib`）做联合验证：
条带重启标记、索引宽度和边界元素在同一次解码中一起校验，输出逐点还原的
合法图元以及精确定位到元素位置的错误报告。

## 质量门禁

| 要求 | 实现 |
| --- | --- |
| 合法图元逐点还原率 100% | 独立 oracle 解码器与生产验证器逐点比对，`point_restore_rate = 1.0` |
| 坏索引进入结果为零 | 越界索引立即重置条带窗口，任何输出三角形都不含越界顶点，`bad_indices_accepted = 0` |
| 错误图元定位准确率 100% | 每个错误记录其元素下标、值和类型，`error_localization_accuracy = 1.0` |
| 上传内存不超过 320 MB | 256 MiB 输入峰值 RSS 约 261 MiB，批量路径不保留逐点数据、零整份拷贝 |
| 解码吞吐不低于基线 82% | 宽度/拓扑特化的扁平扫描循环，实测约为基线的 1.05 倍 |

## TMIB 二进制格式

头部 32 字节（小端），其后为 `element_count` 个固定宽度元素：

| 偏移 | 大小 | 字段 |
| --- | --- | --- |
| 0 | 4 | 魔数 `TMIB` |
| 4 | 2 | 版本，当前为 1 |
| 6 | 1 | 头部大小，当前为 32 |
| 7 | 1 | 保留，必须为 0 |
| 8 | 1 | 拓扑：0 = list，1 = strip |
| 9 | 1 | 是否启用重启标记 |
| 10 | 1 | 索引宽度：1、2 或 4 字节 |
| 11 | 1 | 验证标志位：bit0 重启、bit1 宽度、bit2 边界，7 = 联合模式 |
| 12 | 4 | 保留，必须为 0 |
| 16 | 4 | 顶点数（索引的排他上界） |
| 20 | 4 | 元素数量 |
| 24 | 4 | 重启标记值（0 表示禁用） |
| 28 | 4 | 保留，必须为 0 |

宽度为 1/2 字节时，重启标记按宽度截断，规范值为该宽度的全 1 位模式
（`0xff` / `0xffff` / `0xffffffff`）。

## 联合验证语义

- **重启标记**：strip 拓扑中标记可出现在任意边界（前导、连续、尾部），
  仅用于分隔条带且自身不产生图元；list 拓扑中出现标记记为 `restart_in_list`。
- **索引宽度**：头部只接受 1/2/4 字节；标记值必须能在该宽度内表示，
  否则报 `restart marker does not fit index width`。
- **边界元素**：索引 `>= vertex_count` 记为 `bad_index`，立即清空滑动窗口，
  保证后续三角形不携带该坏值，同时记录精确元素下标。
- **退化三角形**：三个顶点出现重复时静默丢弃，不计入三角形也不报错。
- list 拓扑尾部不足三个元素时记录 `restart_at_boundary`。

## 用法

```bash
make build

# 校验单个文件（默认输出统计；--points 附带逐点还原结果）
./bin/tmib validate --in artifacts/sample.tmib --points

# 精度套件：逐点还原、坏索引零泄漏、错误定位
./bin/tmib accuracy --out artifacts/accuracy-report.json

# 性能与内存门禁（256 MiB / 67,108,864 个 uint32 元素，重复 7 次）
./bin/tmib bench --elements 67108864 --width 4 --repeats 7 \
  --out artifacts/benchmark.json

# 一键跑全部门禁（含损坏文件的非零退出断言）
./scripts/verify.sh
```

## 代码结构

- `internal/tmib/format.go`：头部结构、解析与宽度相关的标记规则。
- `internal/tmib/encode.go`：测试与基准用的编码器。
- `internal/tmib/validate.go`：带完整错误定位的通用联合验证路径。
- `internal/tmib/fast.go`：宽度/拓扑特化的扁平热循环，无错误时零分配。
- `cmd/tmib`：`validate`、`accuracy`、`bench` 三个子命令。
- `scripts/verify.sh`：端到端门禁脚本。
