#include "../src/escframe.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* 128 KB 硬约束 */
#define BUDGET 131072u
#define FRAME_CAP (64u * 1024u)  /* 调用方载荷缓冲 64 KiB */
#define READ_CAP  (16u * 1024u)  /* 套接字读缓冲 16 KiB */

int main(void) {
    /*
     * 模拟单连接的全部驻留内存：解码器结构体 + 载荷缓冲 + 读缓冲。
     * esc_decoder_t 内部不做任何 malloc，因此连接稳态内存完全确定。
     */
    size_t decoder_bytes = sizeof(esc_decoder_t);
    size_t frame_bytes = FRAME_CAP;
    size_t read_bytes = READ_CAP;
    size_t total = decoder_bytes + frame_bytes + read_bytes;

    printf("sizeof(esc_decoder_t) = %zu B\n", decoder_bytes);
    printf("frame buffer           = %zu B\n", frame_bytes);
    printf("read buffer            = %zu B\n", read_bytes);
    printf("per-connection total   = %zu B (budget %u B)\n",
           total, BUDGET);

    if (total >= BUDGET) {
        printf("FAIL: exceeds 128 KB budget\n");
        return 1;
    }

    /* 功能冒烟：确认该配置能处理达到容量的帧且无动态分配需求 */
    uint8_t *frame_buf = malloc(frame_bytes);
    uint8_t *read_buf = malloc(read_bytes);
    if (!frame_buf || !read_buf) {
        printf("FAIL: allocation\n");
        return 1;
    }
    esc_decoder_t d;
    esc_decoder_init(&d, frame_buf, FRAME_CAP);

    /* 构造一个满容量帧，逐 1 字节喂入（最坏切块） */
    memset(frame_buf, 'A', FRAME_CAP);
    size_t wire_len = esc_encoded_len(frame_buf, FRAME_CAP);
    uint8_t *wire = malloc(wire_len);
    if (!wire) { printf("FAIL: wire\n"); return 1; }
    esc_frame_encode(wire, wire_len, frame_buf, FRAME_CAP);

    esc_status_t st = ESC_NEED_MORE;
    for (size_t i = 0; i < wire_len; ++i) {
        st = esc_decoder_feed(&d, wire + i, 1);
        if (st != ESC_NEED_MORE) break;
    }
    int ok = (st == ESC_FRAME && d.frame_len == FRAME_CAP);
    printf("full-frame decode: %s\n", ok ? "OK" : "FAIL");

    free(wire);
    free(read_buf);
    free(frame_buf);
    return ok ? 0 : 1;
}
