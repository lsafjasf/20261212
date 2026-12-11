#define _POSIX_C_SOURCE 200809L
#include "escframe.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/*
 * 用法: escframe <chunk-bytes>
 * 从 stdin 读取转义字节流，按 chunk-bytes 切块喂入解码器，
 * 每个还原帧以 [len] 前缀十六进制转储；错误打印分类与流偏移。
 */

static void dump_frame(const esc_decoder_t *d, unsigned long idx) {
    printf("frame#%lu len=%zu data=", idx, d->frame_len);
    for (size_t i = 0; i < d->frame_len; ++i) {
        printf("%02x", d->frame_buf[i]);
    }
    printf("\n");
}

int main(int argc, char **argv) {
    size_t chunk = (argc > 1) ? strtoul(argv[1], NULL, 10) : 64;
    if (chunk == 0) chunk = 1;

    size_t cap = 64u * 1024u;
    uint8_t *frame_buf = malloc(cap);
    uint8_t *in_buf = malloc(chunk);
    if (!frame_buf || !in_buf) return 2;

    esc_decoder_t d;
    esc_decoder_init(&d, frame_buf, cap);

    unsigned long frames = 0;
    size_t nread;
    esc_status_t st = ESC_NEED_MORE;
    while ((nread = fread(in_buf, 1, chunk, stdin)) > 0) {
        size_t pos = 0;
        while (pos < nread) {
            uint64_t before = d.stream_offset;
            st = esc_decoder_feed(&d, in_buf + pos, nread - pos);
            pos += (size_t)(d.stream_offset - before);
            if (st == ESC_FRAME) {
                dump_frame(&d, frames++);
            } else if (st != ESC_NEED_MORE) {
                fprintf(stderr, "error %s at stream_offset %llu\n",
                        esc_status_str(st),
                        (unsigned long long)d.error_offset);
                free(frame_buf); free(in_buf);
                return 1;
            }
        }
    }

    st = esc_decoder_finish(&d);
    if (st != ESC_OK) {
        fprintf(stderr, "error %s at stream_offset %llu\n",
                esc_status_str(st), (unsigned long long)d.error_offset);
        free(frame_buf); free(in_buf);
        return 1;
    }
    printf("decoded %lu frames cleanly with chunk=%zu\n", frames, chunk);
    free(frame_buf);
    free(in_buf);
    return 0;
}
