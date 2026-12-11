#define _POSIX_C_SOURCE 199309L
#include "../src/escframe.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/*
 * 基线：同样的状态机，但对整段连续缓冲一次性扫描（无切块、无函数调用
 * 重复开销），代表“理想输入”下的解析速度。流式路径以小块喂入，
 * 反映真实 socket 读取。对比两者吞吐即得缓冲边界带来的开销。
 */

static double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

/* 生成带特殊字节的确定性载荷并编码成多帧线流 */
static uint8_t *build_stream(size_t frames, size_t plen, size_t *out_len) {
    size_t cap = frames * (plen * 2 + 1);
    uint8_t *wire = malloc(cap);
    uint8_t *payload = malloc(plen + 1);
    size_t off = 0;
    for (size_t i = 0; i < plen; ++i) {
        payload[i] = (i % 17 == 0) ? ESC_BYTE
                     : (i % 23 == 0) ? TERM_BYTE
                                     : (uint8_t)('a' + (i % 26));
    }
    for (size_t f = 0; f < frames; ++f) {
        size_t n = esc_frame_encode(wire + off, cap - off, payload, plen);
        off += n;
    }
    free(payload);
    *out_len = off;
    return wire;
}

/* 基线：整段一次扫描，仅统计解码字节吞吐 */
static size_t run_baseline(const uint8_t *wire, size_t len,
                           uint8_t *buf, size_t cap, int iters) {
    size_t sink = 0;
    for (int it = 0; it < iters; ++it) {
        esc_decoder_t d;
        esc_decoder_init(&d, buf, cap);
        size_t pos = 0;
        while (pos < len) {
            esc_status_t st = esc_decoder_feed(&d, wire + pos, len - pos);
            size_t used = (size_t)d.stream_offset - pos;
            pos += used;
        if (st == ESC_FRAME) sink += d.frame_len;
            if (st != ESC_FRAME && st != ESC_NEED_MORE) break;
        }
    }
    return sink;
}

/* 流式：固定小块喂入 */
static size_t run_streaming(const uint8_t *wire, size_t len,
                            uint8_t *buf, size_t cap,
                            size_t chunk, int iters) {
    size_t sink = 0;
    for (int it = 0; it < iters; ++it) {
        esc_decoder_t d;
        esc_decoder_init(&d, buf, cap);
        size_t pos = 0;
        while (pos < len) {
            size_t n = len - pos;
            if (n > chunk) n = chunk;
            esc_status_t st = esc_decoder_feed(&d, wire + pos, n);
            size_t used = (size_t)d.stream_offset - pos;
            pos += used;
            if (st == ESC_FRAME) sink += d.frame_len;
            if (st != ESC_FRAME && st != ESC_NEED_MORE) break;
        }
    }
    return sink;
}

int main(void) {
    enum { FRAMES = 20000, PLEN = 512, ITERS = 20, CAP = 1024 };
    size_t len;
    uint8_t *wire = build_stream(FRAMES, PLEN, &len);
    uint8_t *buf = malloc(CAP);

    double t0 = now_sec();
    size_t s0 = run_baseline(wire, len, buf, CAP, ITERS);
    double t1 = now_sec();
    size_t s1 = run_streaming(wire, len, buf, CAP, 64, ITERS);
    double t2 = now_sec();
    size_t s2 = run_streaming(wire, len, buf, CAP, 1, ITERS);
    double t3 = now_sec();

    double base_mbps = (len * ITERS) / (t1 - t0) / 1e6;
    double c64_mbps = (len * ITERS) / (t2 - t1) / 1e6;
    double c1_mbps = (len * ITERS) / (t3 - t2) / 1e6;

    printf("stream=%zu B x%d iters, sink=%zu/%zu/%zu\n",
           len, ITERS, s0, s1, s2);
    printf("baseline (1 shot) : %8.1f MB/s\n", base_mbps);
    printf("streaming 64B blk : %8.1f MB/s  (%+.1f%% vs baseline)\n",
           c64_mbps, 100.0 * (c64_mbps - base_mbps) / base_mbps);
    printf("streaming  1B blk : %8.1f MB/s  (%+.1f%% vs baseline)\n",
           c1_mbps, 100.0 * (c1_mbps - base_mbps) / base_mbps);

    free(buf);
    free(wire);
    return 0;
}
