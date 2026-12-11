# PRC1 前缀压缩流

零依赖 C11 实现的前缀压缩记录编解码器。输入可以按任意字节切分，记录、
回引和解码窗口都跨 `feed` 调用连续；只有整条记录重建完成后才会触发一次
回调。

## 验收结果

最近一次 `make acceptance` 写入
[`artifacts/acceptance-report.json`](artifacts/acceptance-report.json)：

| 要求 | 实测 |
| --- | ---: |
| 单字节分块与整块输出一致 | 100%，20,000 条记录，0 差异 |
| 半记录交付 | 5,448 个前缀切点，0 次意外交付 |
| 每连接解码状态 | 1,638,479 字节；`malloc_usable_size` 1,638,488 字节 |
| 内存上限 | 2,097,152 字节，通过 |
| 单字节/整块解码吞吐比 | 1.311；下限 0.80，通过 |
| 编码吞吐 | 1,288.9 MiB/s |
| 整块/单字节解码吞吐 | 1,849.9 / 2,425.2 MiB/s |

性能数字随主机负载变化。完整验收命令会重新测量，任一项低于门槛即以非零
状态退出。

## 快速开始

```bash
make                # 构建静态库、测试和基准
make test           # 边界、回绕、错误帧和内存测试
make check          # AddressSanitizer + UndefinedBehaviorSanitizer
make acceptance     # 100% 一致性、半记录、内存和吞吐验收
```

解码端最小用法：

```c
#include "prc.h"

static int on_record(void *opaque, uint64_t sequence,
                     const uint8_t *record, size_t length)
{
    /* record 在回调返回后失效；length 已保证完整。 */
    return 0;
}

prc_decoder *decoder = prc_decoder_create();
size_t consumed = 0;

prc_decoder_feed(decoder, some_bytes, some_length, &consumed,
                 on_record, NULL);
prc_decoder_feed(decoder, next_bytes, next_length, &consumed,
                 on_record, NULL);
if (prc_decoder_finish(decoder) != PRC_OK) {
    /* 流结束在半个帧头或半个记录中。 */
}
prc_decoder_destroy(decoder);
```

单字节网络入口可调用内联的 `prc_decoder_feed_byte`，它和通用 `feed` 使用
同一状态机。

编码端先写 8 字节流头，再逐记录调用 `prc_encoder_write`：

```c
uint8_t header[PRC_STREAM_HEADER_BYTES];
prc_stream_header(header);
/* 将 header 写入输出 */

size_t written = 0;
prc_encoder_write(encoder, record, length, destination,
                  prc_encode_bound(length), &written);
```

## 连续性设计

- 流头与帧头各 8 字节，均可用固定小状态机逐字节接收。记录字面量直接写入
  64 KiB 记录缓冲，帧未收齐时不会触发回调。
- 整块 `feed` 与 `feed_byte` 共用同一逐字节状态机，只是外层循环不同；因此
  分块方式不会产生第二条解码路径或语义差异。
- 解码窗口是连接状态的一部分，固定 1.5 MiB。回引以“距当前解码末尾的字节
  距离”表示，源区间允许跨任意输入块，也允许跨环形缓冲区回绕点。
- 只有整帧完成后才把记录追加到窗口并增加序号，因此块边界不会造成窗口
  提前或重复推进。
- 回引要求 `match_len <= back <= history_len`，编码器只发射不重叠的源区间；
  解码器拒绝非法、越窗和自引用帧。
- `prc_decoder_finish` 单独检查 EOF，区分“暂时不完整”和“流被截断”，避免
  半记录被误当成正常结束。

## 内存构成

| 项目 | 字节 |
| --- | ---: |
| 窗口 | 1,572,864 |
| 单记录缓冲 | 65,536 |
| 解码器状态字段 | 79 |
| 合计 | 1,638,479 |

默认 `malloc` 实际可用块为 1,638,488 字节，低于 2 MiB。编码器包含 32 Ki 桶
哈希表和同一窗口，状态为 1,835,032 字节，同样低于上限。

## 格式与 API

帧字段、校验规则和 API 语义见 [`docs/FORMAT.md`](docs/FORMAT.md)。
