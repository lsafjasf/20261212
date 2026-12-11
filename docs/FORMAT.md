# PRC1 线格式与 API 语义

所有整数均为小端。一个流由一个 8 字节流头和零个或多个记录帧组成。

## 流头

| 偏移 | 宽度 | 字段 | 值 |
| ---: | ---: | --- | --- |
| 0 | 4 | magic | ASCII `PRC1` |
| 4 | 1 | version | `1` |
| 5 | 3 | flags | 必须为 `0` |

流头不完整、magic/version/flags 不符时，解码器分别返回 `PRC_ERR_TRUNCATED`
（由 `finish` 判定）或对应的头错误。

## 记录帧

| 偏移 | 宽度 | 字段 |
| ---: | ---: | --- |
| 0 | 2 | `record_len`，完整记录长度，1..65535 |
| 2 | 2 | `match_len`，从窗口回引的长度 |
| 4 | 4 | `back`，回引源起点距当前已解码末尾的距离 |
| 8 | `record_len - match_len` | 字面量 |

重建步骤：

1. 校验 `match_len <= record_len`。
2. 若 `match_len == 0`，要求 `back == 0`。
3. 若 `match_len > 0`，要求 `1 <= back <= history_len` 且
   `match_len <= back`。后者保证源区间完全位于本记录之前，不需要重叠复制。
4. 从窗口逻辑位置 `history_end - back` 复制 `match_len` 字节到记录缓冲。
5. 追加字面量，使总长度达到 `record_len`。
6. 整帧完成后，把完整记录追加到窗口并递增序号，再调用一次记录回调。

窗口更新在回调前完成，因此回调返回后继续 `feed` 可安全引用刚交付的记录。

## 窗口

窗口容量为 1,572,864 字节。它保存最近已交付记录的连续字节流，不是输入块
缓存，所以以下边界都透明：

- 帧头、`back` 字段或字面量被任意切分；
- 一个记录跨越多次 `feed`；
- 一个回引跨越多次 `feed`；
- 回引源跨越 1.5 MiB 环形窗口的回绕点。

窗口只在本记录完整时推进。EOF 时仍有帧头或字面量未收齐，`finish` 返回
`PRC_ERR_TRUNCATED`；此前所有回调都只包含完整记录。

## 编码器约束

编码器维护一个 32 Ki 桶哈希表，键为记录首 4 字节。它只选择窗口内最近一个
候选起点，并比较到当前输入结束或候选起点为止，因此发射的 `match_len` 永远
不超过 `back`。其余字节作为字面量。

单帧输出上界为：

```c
prc_encode_bound(record_len) == 8 + record_len
```

`record_len` 必须位于 1..65535。编码器不写流头，调用方应先写一次
`prc_stream_header()` 返回的 8 字节。

## API 状态

- `prc_decoder_feed`：成功时消费完整输入并返回 `PRC_OK`；失败时
  `consumed` 为已接受的前缀长度。
- `prc_decoder_feed_byte`：单字节内联入口，与通用状态机完全一致。
- `prc_decoder_finish`：仅检查 EOF 是否落在帧边界；不产生记录。
- `prc_decoder_reset`：清空流头和窗口状态，允许复用连接对象。
- 回调返回非零：当前帧已提交，`feed` 返回 `PRC_ERR_CALLBACK`。

记录缓冲在回调和后续 `feed` 期间复用。需要保留记录内容的调用方必须在回调
内复制。

## 错误码

| 状态 | 含义 |
| --- | --- |
| `PRC_ERR_MAGIC` | 流头 magic 错误 |
| `PRC_ERR_VERSION` | 版本不支持 |
| `PRC_ERR_FLAGS` | 保留 flags 非零 |
| `PRC_ERR_RECORD_LENGTH` | `record_len` 为 0 |
| `PRC_ERR_MATCH` | `match_len > record_len` |
| `PRC_ERR_BACKREF` | `back` 与 `match_len` 不匹配、越窗或自引用 |
| `PRC_ERR_TRUNCATED` | `finish` 时流停在半个头或半个记录 |
| `PRC_ERR_CALLBACK` | 记录回调返回非零 |

发生解析错误后，解码器保持失败状态；调用 `prc_decoder_reset` 后可以处理新
连接或新流。
