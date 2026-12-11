#ifndef ESCFRAME_H
#define ESCFRAME_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define ESC_BYTE 0x5Cu   /* '\\' */
#define TERM_BYTE 0x0Au  /* '\n' */
#define ESC_N 0x6Eu      /* 'n'  -> literal newline */

typedef enum esc_status {
    ESC_OK = 0,
    ESC_NEED_MORE = 1,   /* 输入消费完，仍在帧内 */
    ESC_FRAME = 2,       /* 得到一个完整帧 */
    ESC_BAD_ESCAPE = 3,  /* 非法转义序列 */
    ESC_TRUNCATED_ESCAPE = 4, /* 流末尾孤立反斜杠 */
    ESC_MISSING_TERMINATOR = 5, /* 流末尾帧未终止 */
    ESC_FRAME_TOO_LARGE = 6   /* 载荷超出缓冲容量 */
} esc_status_t;

/*
 * 流式转义分帧解码器。固定大小、零堆分配；载荷缓冲由调用方提供。
 * 所有字段对内只读，状态可完整跨 feed() 调用保留。
 */
typedef struct esc_decoder {
    uint8_t *frame_buf;      /* 调用方提供的载荷缓冲 */
    size_t capacity;         /* 载荷缓冲容量（字节） */
    size_t frame_len;        /* 当前帧已还原载荷长度 */
    uint64_t stream_offset;  /* 已消费输入的累计流偏移 */
    uint64_t frame_start;    /* 当前帧首字节的流偏移 */
    uint64_t error_offset;   /* 错误定位偏移（语义见 protocol.md） */
    unsigned int state;      /* 0=NORMAL 1=ESCAPED */
    unsigned int frame_ready; /* 上次 feed 返回完整帧，待调用方取走 */
} esc_decoder_t;

/* 初始化解码器。buf 至少可容纳 cap 字节载荷；cap 为 0 视为非法参数。 */
void esc_decoder_init(esc_decoder_t *d, uint8_t *buf, size_t cap);

/* 复位到初始状态（保留缓冲与容量绑定），用于连接复用。 */
void esc_decoder_reset(esc_decoder_t *d);

/*
 * 喂入一段输入。返回 ESC_FRAME 时 frame_buf[0..frame_len) 为完整帧，
 * 再次调用前会自动开始下一帧；ESC_NEED_MORE 表示全部消费且无完整帧；
 * 其余负值类状态为错误，错误偏移见 error_offset。
 */
esc_status_t esc_decoder_feed(esc_decoder_t *d,
                              const uint8_t *in, size_t in_len);

/* 流结束时调用，报告残留帧的缺失终止/截断转义；干净结束返回 ESC_OK。 */
esc_status_t esc_decoder_finish(esc_decoder_t *d);

/*
 * 编码器：把 payload 转义并追加终止符写入 out。
 * 返回写出的字节数；out 容量不足返回 (size_t)-1。
 */
size_t esc_frame_encode(uint8_t *out, size_t out_cap,
                        const uint8_t *payload, size_t payload_len);

/* 给定载荷长度，线上帧的最坏/精确长度（本编码为确定性展开）。 */
size_t esc_encoded_len(const uint8_t *payload, size_t payload_len);

const char *esc_status_str(esc_status_t s);

#ifdef __cplusplus
}
#endif

#endif /* ESCFRAME_H */
