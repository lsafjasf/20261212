/*
 * test_plb.c - correctness suite for the PLB1 decoder.
 *
 * Verifies the four hard requirements:
 *   1. Legal polylines round-trip point-for-point (100% restore).
 *   2. Truncated vs. misaligned inputs are classified correctly (100%).
 *   3. No bad segment ever enters the result (output untouched on error).
 *   4. Random/fuzz input never crashes and never produces partial output.
 */
#include "../src/plb.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;
static int checks = 0;

#define CHECK(cond)                                                     \
    do {                                                                \
        checks++;                                                       \
        if (!(cond)) {                                                  \
            failures++;                                                 \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        }                                                               \
    } while (0)

/* Deterministic PRNG (xorshift64*) so failures reproduce. */
static uint64_t rng_state = 0x9E3779B97F4A7C15ull;

static uint64_t rng_next(void)
{
    uint64_t x = rng_state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    rng_state = x;
    return x * 0x2545F4914F6CDD1Dull;
}

static int64_t rng_component(uint8_t width)
{
    uint64_t v = rng_next();
    switch (width) {
    case 1: return (int8_t)v;
    case 2: return (int16_t)v;
    case 4: return (int32_t)v;
    default: return (int64_t)v;
    }
}

/* Fill pts with random values that exercise the full width range. */
static void make_points(int64_t *pts, size_t ncomp, uint8_t width)
{
    size_t i;
    for (i = 0; i < ncomp; i++)
        pts[i] = rng_component(width);
    if (ncomp >= 4) { /* force the extremes of the signed range */
        int64_t lo, hi;
        if (width < 8) {
            int64_t half = (int64_t)1 << (width * 8u - 1u);
            lo = -half;        /* most negative representable value */
            hi = half - 1;     /* most positive representable value */
        } else {
            lo = INT64_MIN;
            hi = INT64_MAX;
        }
        pts[0] = lo;
        pts[1] = hi;
        pts[2] = 0;
        pts[3] = -1;
    }
}

/* Sentinel pattern used to prove the decoder never writes on error. */
#define SENTINEL 0x5A5A5A5A5A5A5A5All

static void fill_sentinel(int64_t *out, size_t n)
{
    size_t i;
    for (i = 0; i < n; i++)
        out[i] = (int64_t)SENTINEL;
}

static int all_sentinel(const int64_t *out, size_t n)
{
    size_t i;
    for (i = 0; i < n; i++)
        if (out[i] != (int64_t)SENTINEL)
            return 0;
    return 1;
}

static int all_zero(const int64_t *out, size_t n)
{
    size_t i;
    for (i = 0; i < n; i++)
        if (out[i] != 0)
            return 0;
    return 1;
}

/* No bad segment may enter the result: on error every slot is either
 * untouched (sentinel) or explicitly zeroed by the decoder. */
static int all_clean(const int64_t *out, size_t n)
{
    size_t i;
    for (i = 0; i < n; i++)
        if (out[i] != (int64_t)SENTINEL && out[i] != 0)
            return 0;
    return 1;
}

static int header_is_zero(const plb_header *h)
{
    return h->closed == 0 && h->dim == 0 && h->width == 0 && h->count == 0;
}

/* ------------------------------------------------------------------ */
/* Requirement 1: legal polylines restore point-for-point             */
/* ------------------------------------------------------------------ */

static void test_roundtrip(void)
{
    static const uint8_t widths[] = {1, 2, 4, 8};
    size_t wi;
    int dim, closed, trial;

    for (wi = 0; wi < sizeof(widths); wi++) {
        for (dim = 2; dim <= 3; dim++) {
            for (closed = 0; closed <= 1; closed++) {
                for (trial = 0; trial < 8; trial++) {
                    uint8_t width = widths[wi];
                    uint32_t count = 1u + (uint32_t)(rng_next() % 257u);
                    size_t ncomp = (size_t)count * (size_t)dim;
                    size_t cap = plb_encoded_size((uint8_t)dim, width, count);
                    uint8_t *buf = malloc(cap);
                    int64_t *src = malloc(ncomp * sizeof(int64_t));
                    int64_t *dst = malloc(ncomp * sizeof(int64_t));
                    plb_header hdr;
                    size_t out_len = 0;
                    plb_status st;

                    CHECK(buf && src && dst);
                    if (!buf || !src || !dst) {
                        free(buf); free(src); free(dst);
                        continue;
                    }
                    make_points(src, ncomp, width);
                    memset(dst, 0xA5, ncomp * sizeof(int64_t));

                    st = plb_encode(buf, cap, &out_len, src, count,
                                    (uint8_t)dim, width, (uint8_t)closed);
                    CHECK(st == PLB_OK);
                    CHECK(out_len == cap);

                    memset(&hdr, 0xFF, sizeof(hdr));
                    st = plb_decode(buf, out_len, dst, ncomp, &hdr);
                    CHECK(st == PLB_OK);
                    CHECK(hdr.closed == closed);
                    CHECK(hdr.dim == dim);
                    CHECK(hdr.width == width);
                    CHECK(hdr.count == count);
                    CHECK(memcmp(src, dst, ncomp * sizeof(int64_t)) == 0);

                    free(buf); free(src); free(dst);
                }
            }
        }
    }
}

/* ------------------------------------------------------------------ */
/* Requirements 2+3: truncation/misalignment classification, and      */
/* on every error zero points and an untouched output buffer.         */
/* ------------------------------------------------------------------ */

static void test_truncation_classification(void)
{
    /* A block with a non-trivial payload: 40 3D points, width 4. */
    enum { COUNT = 40, DIM = 3, WIDTH = 4 };
    size_t ncomp = COUNT * DIM;
    size_t total = plb_encoded_size(DIM, WIDTH, COUNT);
    uint8_t *buf = malloc(total);
    int64_t *src = malloc(ncomp * sizeof(int64_t));
    int64_t *dst = malloc(ncomp * sizeof(int64_t));
    size_t out_len = 0, cut;
    plb_header hdr;

    CHECK(buf && src && dst);
    if (!buf || !src || !dst) { free(buf); free(src); free(dst); return; }
    make_points(src, ncomp, WIDTH);
    CHECK(plb_encode(buf, total, &out_len, src, COUNT, DIM, WIDTH, 1) == PLB_OK);
    CHECK(out_len == total);

    /* Every truncated prefix must be classified PLB_ERR_TRUNCATED and
     * must leave the output buffer untouched. */
    for (cut = 0; cut < total; cut++) {
        plb_status st;
        fill_sentinel(dst, ncomp);
        memset(&hdr, 0xFF, sizeof(hdr));
        st = plb_decode(buf, cut, dst, ncomp, &hdr);
        CHECK(st == PLB_ERR_TRUNCATED);
        CHECK(all_sentinel(dst, ncomp));
        CHECK(header_is_zero(&hdr));
    }

    free(buf); free(src); free(dst);
}

/* ------------------------------------------------------------------ */
/* Header fields that are individually valid-looking but illegal,     */
/* with a freshly recomputed header CRC => PLB_ERR_INVALID.           */
/* ------------------------------------------------------------------ */

static uint32_t test_crc32(const uint8_t *data, size_t len)
{
    uint32_t crc = 0xFFFFFFFFu;
    size_t i;
    int k;
    for (i = 0; i < len; i++) {
        crc ^= data[i];
        for (k = 0; k < 8; k++)
            crc = (crc & 1u) ? (0x82F63B78u ^ (crc >> 1)) : (crc >> 1);
    }
    return crc ^ 0xFFFFFFFFu;
}

static void fix_header_crc(uint8_t *buf)
{
    uint32_t c = test_crc32(buf, 12);
    buf[12] = (uint8_t)c;
    buf[13] = (uint8_t)(c >> 8);
    buf[14] = (uint8_t)(c >> 16);
    buf[15] = (uint8_t)(c >> 24);
}

static void expect_invalid(uint8_t *buf, size_t total,
                           int64_t *dst, size_t ncomp)
{
    plb_header hdr;
    plb_status st;
    fix_header_crc(buf);
    fill_sentinel(dst, ncomp);
    memset(&hdr, 0xFF, sizeof(hdr));
    st = plb_decode(buf, total, dst, ncomp, &hdr);
    CHECK(st == PLB_ERR_INVALID);
    CHECK(all_sentinel(dst, ncomp));
    CHECK(header_is_zero(&hdr));
}

static void test_invalid_fields(void)
{
    enum { COUNT = 9, DIM = 2, WIDTH = 2 };
    size_t ncomp = COUNT * DIM;
    size_t total = plb_encoded_size(DIM, WIDTH, COUNT);
    uint8_t *buf = malloc(total);
    int64_t *src = malloc(ncomp * sizeof(int64_t));
    int64_t *dst = malloc(ncomp * sizeof(int64_t));
    size_t out_len = 0;

    CHECK(buf && src && dst);
    if (!buf || !src || !dst) { free(buf); free(src); free(dst); return; }
    make_points(src, ncomp, WIDTH);
    CHECK(plb_encode(buf, total, &out_len, src, COUNT, DIM, WIDTH, 0) == PLB_OK);

    buf[4] = 2;                       expect_invalid(buf, total, dst, ncomp); /* version */
    buf[4] = 1;
    buf[5] = 0xFE;                    expect_invalid(buf, total, dst, ncomp); /* reserved flag bits */
    buf[5] = 0;
    buf[6] = 1;                       expect_invalid(buf, total, dst, ncomp); /* dim 1 */
    buf[6] = 4;                       expect_invalid(buf, total, dst, ncomp); /* dim 4 */
    buf[6] = DIM;
    buf[7] = 3;                       expect_invalid(buf, total, dst, ncomp); /* width 3 */
    buf[7] = 16;                      expect_invalid(buf, total, dst, ncomp); /* width 16 */
    buf[7] = WIDTH;
    buf[8] = 0; buf[9] = 0; buf[10] = 0; buf[11] = 0;
                                      expect_invalid(buf, total, dst, ncomp); /* count 0 */
    buf[8] = 1; buf[9] = 0; buf[10] = 0; buf[11] = 0x20;
                                      expect_invalid(buf, total, dst, ncomp); /* count > max */

    free(buf); free(src); free(dst);
}

/* ------------------------------------------------------------------ */
/* Bad call arguments and output-capacity enforcement.                */
/* ------------------------------------------------------------------ */

static void test_arg_errors(void)
{
    enum { COUNT = 4, DIM = 2, WIDTH = 1 };
    size_t ncomp = COUNT * DIM;
    size_t total = plb_encoded_size(DIM, WIDTH, COUNT);
    uint8_t buf[64];
    int64_t src[COUNT * DIM];
    int64_t dst[COUNT * DIM];
    size_t out_len = 0;
    plb_header hdr;

    make_points(src, ncomp, WIDTH);
    CHECK(plb_encode(buf, sizeof(buf), &out_len, src, COUNT, DIM, WIDTH, 0) == PLB_OK);
    CHECK(out_len == total);

    /* Decode-side argument checks never touch the output buffer. */
    fill_sentinel(dst, ncomp);
    CHECK(plb_decode(NULL, total, dst, ncomp, &hdr) == PLB_ERR_ARG);
    CHECK(plb_decode(buf, total, NULL, ncomp, &hdr) == PLB_ERR_ARG);
    CHECK(plb_decode(buf, total, dst, ncomp - 1, &hdr) == PLB_ERR_ARG);
    CHECK(all_sentinel(dst, ncomp));

    /* encode-side argument checks */
    CHECK(plb_encode(NULL, sizeof(buf), &out_len, src, COUNT, DIM, WIDTH, 0) == PLB_ERR_ARG);
    CHECK(plb_encode(buf, sizeof(buf), NULL, src, COUNT, DIM, WIDTH, 0) == PLB_ERR_ARG);
    CHECK(plb_encode(buf, sizeof(buf), &out_len, NULL, COUNT, DIM, WIDTH, 0) == PLB_ERR_ARG);
    CHECK(plb_encode(buf, total - 1, &out_len, src, COUNT, DIM, WIDTH, 0) == PLB_ERR_ARG);
    CHECK(plb_encode(buf, sizeof(buf), &out_len, src, COUNT, DIM, 3, 0) == PLB_ERR_INVALID);
    CHECK(plb_encode(buf, sizeof(buf), &out_len, src, COUNT, DIM, WIDTH, 2) == PLB_ERR_INVALID);
    CHECK(plb_encode(buf, sizeof(buf), &out_len, src, 0, DIM, WIDTH, 0) == PLB_ERR_INVALID);
    CHECK(plb_encoded_size(DIM, 3, COUNT) == 0);
    CHECK(plb_encoded_size(4, WIDTH, COUNT) == 0);
    CHECK(plb_encoded_size(DIM, WIDTH, 0) == 0);
    CHECK(plb_encoded_size(DIM, WIDTH, PLB_MAX_POINTS + 1) == 0);
}

/* ------------------------------------------------------------------ */
/* Requirement 4: fuzz - random buffers never crash, never emit       */
/* partial output, and errors always carry a classification.          */
/* ------------------------------------------------------------------ */

static void test_fuzz(void)
{
    enum { MAXLEN = 4096, ITER = 20000 };
    uint8_t *buf = malloc(MAXLEN);
    int64_t *dst = malloc(256 * sizeof(int64_t));
    plb_header hdr;
    int iter;

    CHECK(buf && dst);
    if (!buf || !dst) { free(buf); free(dst); return; }

    for (iter = 0; iter < ITER; iter++) {
        size_t len = (size_t)(rng_next() % MAXLEN);
        size_t i;
        plb_status st;
        for (i = 0; i < len; i++)
            buf[i] = (uint8_t)rng_next();
        if ((iter & 3) == 0 && len >= 4)
            memcpy(buf, "PLB1", 4); /* raise hit rate past the magic gate */

        fill_sentinel(dst, 256);
        memset(&hdr, 0xFF, sizeof(hdr));
        st = plb_decode(buf, len, dst, 256, &hdr);
        CHECK(st == PLB_OK || st == PLB_ERR_TRUNCATED ||
              st == PLB_ERR_MISALIGNED || st == PLB_ERR_INVALID ||
              st == PLB_ERR_CORRUPT || st == PLB_ERR_ARG);
        if (st != PLB_OK) {
            CHECK(all_clean(dst, 256));
            CHECK(header_is_zero(&hdr));
        } else {
            /* Random data almost never passes both CRCs; if it does the
             * header must be fully consistent with the decoded block. */
            CHECK(hdr.count >= 1 && hdr.count <= PLB_MAX_POINTS);
            CHECK(hdr.dim == 2 || hdr.dim == 3);
            CHECK(hdr.width == 1 || hdr.width == 2 ||
                  hdr.width == 4 || hdr.width == 8);
        }
    }

    /* Mutation fuzz: corrupt valid blocks at random offsets. */
    {
        enum { COUNT = 23, DIM = 3, WIDTH = 2 };
        size_t ncomp = COUNT * DIM;
        size_t total = plb_encoded_size(DIM, WIDTH, COUNT);
        int64_t *src = malloc(ncomp * sizeof(int64_t));
        size_t out_len = 0;
        int m;

        CHECK(src != NULL);
        if (!src) { free(buf); free(dst); return; }
        make_points(src, ncomp, WIDTH);
        CHECK(plb_encode(buf, MAXLEN, &out_len, src, COUNT, DIM, WIDTH, 1) == PLB_OK);
        CHECK(out_len == total);

        for (m = 0; m < ITER; m++) {
            size_t pos = (size_t)(rng_next() % total);
            uint8_t save = buf[pos];
            plb_status st;
            buf[pos] ^= (uint8_t)(1u << (rng_next() % 8));

            fill_sentinel(dst, 256);
            memset(&hdr, 0xFF, sizeof(hdr));
            st = plb_decode(buf, total, dst, 256, &hdr);
            CHECK(st != PLB_OK); /* single-bit damage must always be caught */
            CHECK(all_clean(dst, 256));
            CHECK(header_is_zero(&hdr));
            buf[pos] = save;
        }
        free(src);
    }

    free(buf); free(dst);
}

static void test_misalignment_classification(void)
{
    enum { COUNT = 17, DIM = 2, WIDTH = 2 };
    size_t ncomp = COUNT * DIM;
    size_t total = plb_encoded_size(DIM, WIDTH, COUNT);
    uint8_t *buf = malloc(total + 64);
    int64_t *src = malloc(ncomp * sizeof(int64_t));
    int64_t *dst = malloc(ncomp * sizeof(int64_t));
    size_t out_len = 0, extra, i;
    plb_header hdr;
    plb_status st;

    CHECK(buf && src && dst);
    if (!buf || !src || !dst) { free(buf); free(src); free(dst); return; }
    make_points(src, ncomp, WIDTH);
    CHECK(plb_encode(buf, total, &out_len, src, COUNT, DIM, WIDTH, 0) == PLB_OK);

    /* Trailing garbage of any length => misaligned. */
    for (extra = 1; extra <= 33; extra += 8) {
        for (i = 0; i < extra; i++)
            buf[total + i] = (uint8_t)rng_next();
        fill_sentinel(dst, ncomp);
        memset(&hdr, 0xFF, sizeof(hdr));
        st = plb_decode(buf, total + extra, dst, ncomp, &hdr);
        CHECK(st == PLB_ERR_MISALIGNED);
        CHECK(all_sentinel(dst, ncomp));
        CHECK(header_is_zero(&hdr));
    }

    /* Corrupted magic => misaligned (decoder lost sync). */
    {
        uint8_t save = buf[0];
        buf[0] = (uint8_t)(save ^ 0xFF);
        fill_sentinel(dst, ncomp);
        memset(&hdr, 0xFF, sizeof(hdr));
        st = plb_decode(buf, total, dst, ncomp, &hdr);
        CHECK(st == PLB_ERR_MISALIGNED);
        CHECK(all_sentinel(dst, ncomp));
        buf[0] = save;
    }

    /* Corrupted header field without fixing the header CRC => misaligned. */
    {
        uint8_t save = buf[7];
        buf[7] = 3; /* width 3, but header CRC no longer matches */
        fill_sentinel(dst, ncomp);
        memset(&hdr, 0xFF, sizeof(hdr));
        st = plb_decode(buf, total, dst, ncomp, &hdr);
        CHECK(st == PLB_ERR_MISALIGNED);
        CHECK(all_sentinel(dst, ncomp));
        buf[7] = save;
    }

    /* Corrupted header CRC field itself => misaligned. */
    {
        uint8_t save = buf[12];
        buf[12] ^= 0x01;
        fill_sentinel(dst, ncomp);
        memset(&hdr, 0xFF, sizeof(hdr));
        st = plb_decode(buf, total, dst, ncomp, &hdr);
        CHECK(st == PLB_ERR_MISALIGNED);
        CHECK(all_sentinel(dst, ncomp));
        buf[12] = save;
    }

    /* Payload bit flip with intact framing => corrupt, still zero output. */
    {
        size_t pos = PLB_HEADER_SIZE + 5;
        uint8_t save = buf[pos];
        buf[pos] ^= 0x40;
        fill_sentinel(dst, ncomp);
        memset(&hdr, 0xFF, sizeof(hdr));
        st = plb_decode(buf, total, dst, ncomp, &hdr);
        CHECK(st == PLB_ERR_CORRUPT);
        CHECK(all_zero(dst, ncomp)); /* written region is zeroed on corrupt */
        CHECK(header_is_zero(&hdr));
        buf[pos] = save;
    }

    /* Sanity: the restored buffer still decodes perfectly. */
    fill_sentinel(dst, ncomp);
    st = plb_decode(buf, total, dst, ncomp, &hdr);
    CHECK(st == PLB_OK);
    CHECK(memcmp(src, dst, ncomp * sizeof(int64_t)) == 0);

    free(buf); free(src); free(dst);
}

int main(void)
{
    test_roundtrip();
    test_truncation_classification();
    test_misalignment_classification();
    test_invalid_fields();
    test_arg_errors();
    test_fuzz();

    printf("checks: %d, failures: %d\n", checks, failures);
    if (failures == 0)
        printf("ALL TESTS PASSED\n");
    return failures ? 1 : 0;
}
