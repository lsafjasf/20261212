#include "../src/escframe.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;
static int checks = 0;

#define CHECK(cond) do { \
    ++checks; \
    if (!(cond)) { \
        ++failures; \
        printf("  FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
    } \
} while (0)

#define CHECK_EQ_INT(a, b) do { \
    long _va = (long)(a), _vb = (long)(b); \
    ++checks; \
    if (_va != _vb) { \
        ++failures; \
        printf("  FAIL %s:%d: %s=%ld != %s=%ld\n", \
               __FILE__, __LINE__, #a, _va, #b, _vb); \
    } \
} while (0)

/* 以给定块大小把整段输入喂给解码器，收集第一个返回非 NEED_MORE 的结果。 */
typedef struct run_result {
    esc_status_t status;
    esc_decoder_t dec;
} run_result_t;

static run_result_t run_stream(const uint8_t *in, size_t len,
                               size_t chunk, uint8_t *buf, size_t cap) {
    run_result_t r;
    esc_decoder_init(&r.dec, buf, cap);
    r.status = ESC_NEED_MORE;
    for (size_t off = 0; off < len; off += chunk) {
        size_t n = len - off;
        if (n > chunk) n = chunk;
        r.status = esc_decoder_feed(&r.dec, in + off, n);
        if (r.status != ESC_NEED_MORE) return r;
    }
    if (r.status == ESC_NEED_MORE) {
        r.status = esc_decoder_finish(&r.dec);
    }
    return r;
}

/* 构造多帧输入并逐块解码，校验每一帧与帧计数。 */
static void decode_all_chunks(const uint8_t *in, size_t len, size_t chunk,
                              const uint8_t **want, const size_t *want_len,
                              int want_frames, esc_status_t want_final) {
    uint8_t buf[4096];
    esc_decoder_t d;
    esc_decoder_init(&d, buf, sizeof(buf));
    int got = 0;
    esc_status_t st = ESC_NEED_MORE;
    size_t pos = 0;
    while (pos < len) {
        size_t n = len - pos;
        if (n > chunk) n = chunk;
        const uint8_t *p = in + pos;
        size_t plen = n;
        do {
            uint64_t before = d.stream_offset;
            st = esc_decoder_feed(&d, p, plen);
            size_t used = (size_t)(d.stream_offset - before);
            p += used;
            plen -= used;
            pos += used;
            if (st == ESC_FRAME) {
                CHECK(got < want_frames);
                if (got < want_frames) {
                    CHECK_EQ_INT(d.frame_len, want_len[got]);
                    CHECK(memcmp(d.frame_buf, want[got],
                                 want_len[got]) == 0);
                }
                ++got;
            } else if (st != ESC_NEED_MORE) {
                goto finished;
            }
        } while (plen > 0);
    }
    if (st == ESC_FRAME) st = ESC_OK; /* 最后一个完整帧后流即结束 */
finished:
    if (st == ESC_NEED_MORE) st = esc_decoder_finish(&d);
    CHECK_EQ_INT(got, want_frames);
    CHECK_EQ_INT(st, want_final);
}

static void test_basic_frames(void) {
    uint8_t buf[256];

    /* 简单帧 "abc\n" */
    {
        uint8_t in[] = {'a','b','c', TERM_BYTE};
        run_result_t r = run_stream(in, sizeof(in), sizeof(in),
                                    buf, sizeof(buf));
        CHECK_EQ_INT(r.status, ESC_FRAME);
        CHECK_EQ_INT(r.dec.frame_len, 3);
        CHECK(memcmp(r.dec.frame_buf, "abc", 3) == 0);
    }

    /* 空帧：单独一个终止符 */
    {
        uint8_t in[] = {TERM_BYTE};
        run_result_t r = run_stream(in, 1, 1, buf, sizeof(buf));
        CHECK_EQ_INT(r.status, ESC_FRAME);
        CHECK_EQ_INT(r.dec.frame_len, 0);
    }

    /* 双反斜杠还原成单个反斜杠 */
    {
        uint8_t in[] = {'a', ESC_BYTE, ESC_BYTE, 'b', TERM_BYTE};
        uint8_t want[] = {'a', ESC_BYTE, 'b'};
        for (size_t chunk = 1; chunk <= sizeof(in); ++chunk) {
            run_result_t r = run_stream(in, sizeof(in), chunk,
                                        buf, sizeof(buf));
            CHECK_EQ_INT(r.status, ESC_FRAME);
            CHECK_EQ_INT(r.dec.frame_len, sizeof(want));
            CHECK(memcmp(r.dec.frame_buf, want, sizeof(want)) == 0);
        }
    }

    /* \n 转义还原成载荷内换行 */
    {
        uint8_t in[] = {'x', ESC_BYTE, ESC_N, 'y', TERM_BYTE};
        uint8_t want[] = {'x', TERM_BYTE, 'y'};
        for (size_t chunk = 1; chunk <= sizeof(in); ++chunk) {
            run_result_t r = run_stream(in, sizeof(in), chunk,
                                        buf, sizeof(buf));
            CHECK_EQ_INT(r.status, ESC_FRAME);
            CHECK_EQ_INT(r.dec.frame_len, sizeof(want));
            CHECK(memcmp(r.dec.frame_buf, want, sizeof(want)) == 0);
        }
    }
}

static void test_multi_frames(void) {
    /* 三个帧，含空帧与特殊字节，按 1..4 字节切块结果必须一致 */
    uint8_t in[] = {
        'a','b', TERM_BYTE,
        TERM_BYTE,
        ESC_BYTE, ESC_BYTE, ESC_BYTE, ESC_N, TERM_BYTE
    };
    const uint8_t f0[] = {'a','b'};
    const uint8_t f1[] = {0};
    const uint8_t f2[] = {ESC_BYTE, TERM_BYTE};
    const uint8_t *want[] = {f0, f1, f2};
    const size_t want_len[] = {2, 0, 2};
    for (size_t chunk = 1; chunk <= 4; ++chunk) {
        decode_all_chunks(in, sizeof(in), chunk, want, want_len, 3, ESC_OK);
    }
}

/* 同一输入按所有块大小运行，错误码与偏移必须完全一致。 */
static void assert_error_stable(const uint8_t *in, size_t len,
                                esc_status_t want_status,
                                uint64_t want_offset) {
    uint8_t buf[256];
    for (size_t chunk = 1; chunk <= len; ++chunk) {
        run_result_t r = run_stream(in, len, chunk, buf, sizeof(buf));
        if (r.status != want_status || r.dec.error_offset != want_offset) {
            ++failures;
            printf("  FAIL chunk=%zu got=%s@%llu want=%s@%llu\n",
                   chunk, esc_status_str(r.status),
                   (unsigned long long)r.dec.error_offset,
                   esc_status_str(want_status),
                   (unsigned long long)want_offset);
        }
        ++checks;
    }
}

static void test_error_classification(void) {
    /* 非法转义：反斜杠后随普通字母，偏移指向反斜杠(3) */
    {
        uint8_t in[] = {'a','b','c', ESC_BYTE, 'z', TERM_BYTE};
        assert_error_stable(in, sizeof(in), ESC_BAD_ESCAPE, 3);
    }

    /* 非法转义：反斜杠后直接是裸终止符，仍判非法转义 */
    {
        uint8_t in[] = {'a', ESC_BYTE, TERM_BYTE};
        assert_error_stable(in, sizeof(in), ESC_BAD_ESCAPE, 1);
    }

    /* 截断转义：流末尾孤立反斜杠 */
    {
        uint8_t in[] = {'a','b', ESC_BYTE};
        assert_error_stable(in, sizeof(in), ESC_TRUNCATED_ESCAPE, 2);
    }

    /* 缺失终止符：有载荷但流结束无 \n，偏移指向帧首(0) */
    {
        uint8_t in[] = {'a','b','c'};
        assert_error_stable(in, sizeof(in), ESC_MISSING_TERMINATOR, 0);
    }

    /* 第二帧缺终止：偏移指向第二帧首字节 */
    {
        uint8_t in[] = {'a', TERM_BYTE, 'x','y'};
        /* run_stream 只取首个非 NEED_MORE 结果，这里手动分两阶段 */
        uint8_t buf[16];
        esc_decoder_t d;
        esc_decoder_init(&d, buf, sizeof(buf));
        esc_status_t s1 = esc_decoder_feed(&d, in, 2);
        CHECK_EQ_INT(s1, ESC_FRAME);
        esc_status_t s2 = esc_decoder_feed(&d, in + 2, 2);
        CHECK_EQ_INT(s2, ESC_NEED_MORE);
        esc_status_t s3 = esc_decoder_finish(&d);
        CHECK_EQ_INT(s3, ESC_MISSING_TERMINATOR);
        CHECK_EQ_INT(d.error_offset, 2);
    }

    /* 连续四个反斜杠 = 两个合法双反斜杠，绝不能误判 */
    {
        uint8_t in[] = {ESC_BYTE, ESC_BYTE, ESC_BYTE, ESC_BYTE, TERM_BYTE};
        uint8_t buf[16];
        for (size_t chunk = 1; chunk <= sizeof(in); ++chunk) {
            run_result_t r = run_stream(in, sizeof(in), chunk,
                                        buf, sizeof(buf));
            CHECK_EQ_INT(r.status, ESC_FRAME);
            CHECK_EQ_INT(r.dec.frame_len, 2);
            CHECK(r.dec.frame_buf[0] == ESC_BYTE);
            CHECK(r.dec.frame_buf[1] == ESC_BYTE);
        }
    }

    /* 奇数个反斜杠结尾：最后一个为孤立转义 */
    {
        uint8_t in[] = {ESC_BYTE, ESC_BYTE, ESC_BYTE};
        assert_error_stable(in, sizeof(in), ESC_TRUNCATED_ESCAPE, 2);
    }
}

static void test_frame_too_large(void) {
    /* 容量 3，载荷第 4 字节（流偏移 3）越界，且对切块稳定 */
    uint8_t in[] = {'a','b','c','d', TERM_BYTE};
    uint8_t small[3];
    for (size_t chunk = 1; chunk <= sizeof(in); ++chunk) {
        run_result_t r = run_stream(in, sizeof(in), chunk,
                                    small, sizeof(small));
        CHECK_EQ_INT(r.status, ESC_FRAME_TOO_LARGE);
        CHECK_EQ_INT(r.dec.error_offset, 3);
    }
}

/* 全 256 字节值往返：编码后按多种切块解码，必须逐字节还原。 */
static void test_exhaustive_roundtrip(void) {
    uint8_t payload[256];
    for (int i = 0; i < 256; ++i) payload[i] = (uint8_t)i;

    uint8_t wire[600];
    size_t wlen = esc_frame_encode(wire, sizeof(wire),
                                   payload, sizeof(payload));
    CHECK(wlen != (size_t)-1);
    CHECK_EQ_INT(wlen, esc_encoded_len(payload, sizeof(payload)));

    uint8_t buf[300];
    size_t chunks[] = {1, 2, 3, 5, 7, 13, 31, 64, 128, 300, 600};
    for (size_t ci = 0; ci < sizeof(chunks) / sizeof(chunks[0]); ++ci) {
        run_result_t r = run_stream(wire, wlen, chunks[ci],
                                    buf, sizeof(buf));
        CHECK_EQ_INT(r.status, ESC_FRAME);
        CHECK_EQ_INT(r.dec.frame_len, sizeof(payload));
        CHECK(memcmp(r.dec.frame_buf, payload, sizeof(payload)) == 0);
    }
}

/* 随机载荷 + 随机切块的多帧往返，跑足够多轮统计还原率。 */
static void test_random_roundtrip(unsigned seed) {
    srand(seed);
    enum { FRAMES = 200, MAXP = 192, DEC_CAP = 256,
           WIRECAP = FRAMES * (MAXP * 2 + 1) };
    uint8_t *wire = malloc(WIRECAP);
    uint8_t *payloads = malloc(FRAMES * MAXP);
    size_t *plens = malloc(FRAMES * sizeof(size_t));
    uint8_t *buf = malloc(DEC_CAP);
    CHECK(wire && payloads && plens && buf);

    size_t wlen = 0;
    for (int f = 0; f < FRAMES; ++f) {
        size_t plen = (size_t)(rand() % (MAXP + 1));
        plens[f] = plen;
        for (size_t i = 0; i < plen; ++i) {
            /* 让特殊字节出现得更频繁 */
            int pick = rand() % 10;
            payloads[f * MAXP + i] =
                (pick < 2) ? ESC_BYTE : (pick < 4) ? TERM_BYTE
                                                    : (uint8_t)(rand() & 0xFF);
        }
        size_t n = esc_frame_encode(wire + wlen, WIRECAP - wlen,
                                    payloads + f * MAXP, plen);
        CHECK(n != (size_t)-1);
        wlen += n;
    }

    /* 对每一轮随机切块做完整解码，所有帧必须精确还原 */
    for (int trial = 0; trial < 8; ++trial) {
        esc_decoder_t d;
        esc_decoder_init(&d, buf, DEC_CAP);
        size_t pos = 0;
        int got = 0;
        esc_status_t st = ESC_NEED_MORE;
        while (pos < wlen) {
            size_t chunk = (size_t)(1 + rand() % 17);
            size_t n = wlen - pos;
            if (n > chunk) n = chunk;
            const uint8_t *p = wire + pos;
            size_t plen = n;
            do {
                uint64_t before = d.stream_offset;
                st = esc_decoder_feed(&d, p, plen);
                size_t used = (size_t)(d.stream_offset - before);
                p += used; plen -= used; pos += used;
                if (st == ESC_FRAME) {
                    CHECK(got < FRAMES);
                    if (got < FRAMES) {
                        CHECK_EQ_INT(d.frame_len, plens[got]);
                        CHECK(memcmp(d.frame_buf,
                                     payloads + got * MAXP,
                                     plens[got]) == 0);
                    }
                    ++got;
                } else if (st != ESC_NEED_MORE) {
                    goto rdone;
                }
            } while (plen > 0);
        }
rdone:
        if (st == ESC_NEED_MORE || st == ESC_FRAME) st = esc_decoder_finish(&d);
        CHECK_EQ_INT(got, FRAMES);
        CHECK_EQ_INT(st, ESC_OK);
    }
    free(wire); free(payloads); free(plens); free(buf);
}

static void test_encoder_bounds(void) {
    uint8_t out[8];
    uint8_t payload[] = {ESC_BYTE, TERM_BYTE, 'a'};
    /* 需要 2+2+1+1 = 6 字节 */
    CHECK_EQ_INT(esc_encoded_len(payload, 3), 6);
    CHECK_EQ_INT((long)esc_frame_encode(out, 6, payload, 3), 6);
    CHECK_EQ_INT((long)esc_frame_encode(out, 5, payload, 3), -1);
}

int main(void) {
    test_basic_frames();
    test_multi_frames();
    test_error_classification();
    test_frame_too_large();
    test_exhaustive_roundtrip();
    test_random_roundtrip(12345u);
    test_random_roundtrip(98765u);
    test_encoder_bounds();

    printf("checks=%d failures=%d\n", checks, failures);
    return failures ? 1 : 0;
}
