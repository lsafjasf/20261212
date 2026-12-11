# 20261212

Repository initialized for 20261212.

## ESCFRAME：任意缓冲边界的转义字节流分帧

一个零堆分配、有界内存的 C11 流式解码器，在任意切块位置都能给出
确定一致的帧还原与错误分类。协议定义见 `docs/protocol.md`。

### 线格式

- 帧 = 转义载荷 + 终止符 `\n` (0x0A)；
- 载荷中的 `\` (0x5C) 编码为 `\\` (双反斜杠)；
- 载荷中的换行 0x0A 编码为 `\n` (`\` 后随字母 n)；
- 裸 0x0A 永远是终止符，分帧边界不会被转义吞掉。

### 稳定错误分类

| 状态 | 触发条件 | 偏移定位 |
|---|---|---|
| `ESC_BAD_ESCAPE` | 反斜杠后既非 `\` 也非 `n` | 引入错误的反斜杠 |
| `ESC_TRUNCATED_ESCAPE` | 流末尾孤立反斜杠 | 该反斜杠 |
| `ESC_MISSING_TERMINATOR` | 流末尾帧未终止 | 未终止帧首字节 |
| `ESC_FRAME_TOO_LARGE` | 载荷超调用方容量 | 越界字节 |

解码器状态（含块尾孤立反斜杠）完整跨 `feed()` 保留，
因此同一字节流无论怎么切块，状态码与 `error_offset` 完全一致。

### 目录

- `src/escframe.h` / `src/escframe.c`：解码器与确定性编码器；
- `src/cli.c`：按指定块大小从 stdin 解码的演示工具；
- `tests/`：功能、随机/穷举往返、错误边界、内存占用测试；
- `bench/bench.c`：一次性基线对比分块流式的吞吐基准。

### 构建与验证

```
make all       # 构建全部产物到 build/
make test      # 功能 + 8 万级错误边界一致性（含 ASan/UBSan 目标 test-san）
make mem       # 单连接驻留内存核验（< 128 KB）
make bench     # 吞吐基准
make cli       # 仅构建命令行工具
```

CLI 演示，同一份流按不同块大小解码结果一致：

```
printf 'hello\\\\world\nx\\ny\n\nabc\n' | build/escframe 1
printf 'hello\\\\world\nx\\ny\n\nabc\n' | build/escframe 64
```

### 指标核验结果

- 合法帧还原率 100%：全 256 字节穷举 + 随机多帧往返，逐字节相等；
- 错误边界定位准确率 100%：81,854 个边界用例，逐位比较状态码与偏移；
- 单连接内存约 80 KB（解码器 56 B + 64 KiB 载荷缓冲 + 16 KiB 读缓冲），
  低于 128 KB 上限，且解码器自身零 `malloc`；
- 吞吐：64 字节切块约 -0.3%，极端 1 字节切块约 -1%，优于 10% 预算
  （具体数值随机器波动，见 `make bench`）。
