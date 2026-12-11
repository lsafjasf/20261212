# Sparse Bitmap

一个面向 64 位无符号整数的分层稀疏位图容器。数据按
`shard(32 bit) / container(16 bit) / value(16 bit)` 寻址；每个容器根据实际
基数自动在数组、位图和连续段（run）之间选择成本最低的表示。

## 设计

- **长零段**：没有值的 shard 和 container 不占存储。
- **长一段**：连续区间使用 run 容器，一个容器无论包含多少连续值都只保留
  少量 run。
- **多级组合**：`unordered_map` 定位 shard，shard 内使用按 container 编号
  排序的紧凑数组；稀疏和密集容器可以混合存在。
- **分片预算**：每个 shard 独立执行 `max_cardinality`（逻辑值数量）和
  `max_containers`（容器数量）预算。范围写入先完整预检，失败不会留下半个
  区间。
- **全局边界**：`max_shards` 限制分片数量，`max_serialized_bytes` 限制
  反序列化输入大小。

默认预算为每 shard 16,777,216 个逻辑值、65,536 个容器、最多 65,536 个
shard，序列化输入上限 192 MiB。

## 构建与验证

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
```

单独运行完整基准：

```bash
./build/sparse_bitmap_benchmark --enforce-targets
```

`--quick` 使用较小数据集；`--enforce-targets` 会强制检查峰值 RSS 不超过
192 MiB，且查询吞吐不低于有序数组基线的 70%。

本机 Release 实测（3,145,728 个值、257 个 shard、1,016,264 个容器）：

| 指标 | 结果 |
| --- | ---: |
| 合法集合往返还原 | 100% 精确一致 |
| 越界容器编号拒绝 | 100% |
| 峰值 RSS | 约 163 MiB |
| 查询吞吐 | 约为基线的 147% |

数值随编译器和机器变化，验收以 `--enforce-targets` 的退出码为准。

## API

```cpp
#include "sparse_bitmap/sparse_bitmap.h"

sparsebitmap::Limits limits;
limits.shard.max_cardinality = 1'000'000;
limits.shard.max_containers = 256;

sparsebitmap::SparseBitmap bitmap(limits);
bitmap.insert(42);
bitmap.insert_range(1'000, 1'000'000);  // 半开区间 [first, last)

bool present = bitmap.contains(42);
auto values = bitmap.values();

std::vector<std::uint8_t> bytes = bitmap.serialize();
sparsebitmap::SparseBitmap restored(limits);
std::string error;
auto status =
    sparsebitmap::SparseBitmap::deserialize(bytes, restored, &error);
```

所有写入接口返回 `Status`。预算不足时返回
`shard_cardinality_exceeded`、`shard_container_limit_exceeded` 或
`shard_limit_exceeded`，不会静默扩容。

反序列化先构造临时对象，完整校验成功后才替换输出对象，因此失败时输出对象
保持原状。容器编号、顺序、类型、载荷长度、基数、位图 popcount、run 重叠、
尾部多余字节和 CRC32 都会校验。

## 序列化格式

所有整数均为小端序，格式版本为 1：

```text
"SBMAP001" | version:u16 | flags:u16
max_cardinality:u64 | max_containers:u32 | max_shards:u32
shard_count:u32
  shard_key:u32 | container_count:u32
    container_number:u32 | kind:u8 | reserved:u8[3]
    cardinality:u32 | payload_size:u32 | payload
crc32:u32
```

`container_number` 虽然编码为 32 位，但合法范围仅为 `0..65535`；越界值会在
反序列化时以 `invalid_container_number` 拒绝。容器按编号严格递增，shard
按 key 严格递增。

载荷编码：

- `array`：`cardinality` 个 `u16`，严格递增。
- `bitmap`：1024 个 `u64`（65,536 位），popcount 必须等于声明的基数。
- `run`：若干 `(first:u16, last:u16)`，按序且不能重叠或相邻。

## 复杂度

- 点查询：期望 `O(1)` shard 定位，加容器内 `O(log n)` 或位测试。
- 点写入：数组容器为 `O(n)`，run/位图容器为 `O(log r)` 或 `O(1)`；
  容器按成本阈值自适应转换。
- 范围写入：按受影响的 container 数处理，长连续区间不会逐值展开。

## 线程模型

构建完成后可并发只读查询；写入和序列化需要外部同步。
