/*
 * bench_plb.c - throughput and memory budget check for the PLB1 decoder.
 *
 * Requirement: the jointly-validating decoder may cost at most 10% of
 * decode throughput versus a raw (validation-free) payload unpack, and
 * the whole process must stay under 128 MB of memory.
 */
#define _POSIX_C_SOURCE 199309L

#include "../src/plb.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define COUNT 1048576u /* 1M points: the largest block the format allows */
#define DIM 3u
#define WIDTH 4u
#define REPS 7

static double now_sec(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

/* Raw payload unpack: identical inner loop to the decoder, but with no
 * magic/header/length/CRC validation. This is the throughput baseline. */
static void raw_decode(const uint8_t *p, int64_t *out, size_t ncomp, uint8_t width)
{
    size_t i;
    uint8_t b;
    for (i = 0; i < ncomp; i++) {
        uint64_t v = 0;
        for (b = 0; b < width; b++)
            v |= (uint64_t)p[i * width + b] << (8u * b);
        if (width < 8u) {
            uint64_t sign = 1ull << (width * 8u - 1u);
            if (v & sign)
                v |= ~((1ull << (width * 8u)) - 1u);
        }
        out[i] = (int64_t)v;
    }
}

static long peak_rss_kb(void)
{
    FILE *f = fopen("/proc/self/status", "r");
    char line[256];
    long kb = -1;
    if (!f)
        return -1;
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, "VmHWM:", 6) == 0) {
            kb = strtol(line + 6, NULL, 10);
            break;
        }
    }
    fclose(f);
    return kb;
}

int main(void)
{
    const size_t ncomp = (size_t)COUNT * DIM;
    const size_t total = plb_encoded_size(DIM, WIDTH, COUNT);
    const double mib = (double)total / (1024.0 * 1024.0);
    uint8_t *buf;
    int64_t *src, *dst;
    plb_header hdr;
    size_t out_len = 0;
    double t_raw = 1e30, t_full = 1e30, t0;
    int r, fail = 0;
    long rss_kb;

    buf = malloc(total);
    src = malloc(ncomp * sizeof(int64_t));
    dst = malloc(ncomp * sizeof(int64_t));
    if (!buf || !src || !dst) {
        fprintf(stderr, "allocation failed\n");
        return 2;
    }

    /* Deterministic pseudo-random points across the full int32 range. */
    {
        uint64_t s = 0x123456789ABCDEFull;
        size_t i;
        for (i = 0; i < ncomp; i++) {
            s ^= s >> 12; s ^= s << 25; s ^= s >> 27;
            src[i] = (int32_t)(s * 0x2545F4914F6CDD1Dull);
        }
    }

    if (plb_encode(buf, total, &out_len, src, COUNT, DIM, WIDTH, 1) != PLB_OK) {
        fprintf(stderr, "encode failed\n");
        return 2;
    }
    if (plb_decode(buf, out_len, dst, ncomp, &hdr) != PLB_OK ||
        memcmp(src, dst, ncomp * sizeof(int64_t)) != 0) {
        fprintf(stderr, "round-trip mismatch\n");
        return 2;
    }

    for (r = 0; r < REPS; r++) {
        t0 = now_sec();
        raw_decode(buf + PLB_HEADER_SIZE, dst, ncomp, WIDTH);
        t0 = now_sec() - t0;
        if (t0 < t_raw)
            t_raw = t0;

        t0 = now_sec();
        if (plb_decode(buf, out_len, dst, ncomp, &hdr) != PLB_OK) {
            fprintf(stderr, "decode failed in bench\n");
            return 2;
        }
        t0 = now_sec() - t0;
        if (t0 < t_full)
            t_full = t0;
    }

    rss_kb = peak_rss_kb();

    printf("block: %u points, dim %u, width %u, encoded %.2f MiB\n",
           COUNT, DIM, WIDTH, mib);
    printf("raw payload unpack : %8.2f MB/s  (%7.3f ms)\n",
           mib / t_raw, t_raw * 1e3);
    printf("validating decode  : %8.2f MB/s  (%7.3f ms)\n",
           mib / t_full, t_full * 1e3);
    printf("throughput drop    : %6.2f %%  (budget 10 %%)\n",
           (t_full - t_raw) / t_raw * 100.0);
    printf("peak RSS           : %ld MB  (budget 128 MB)\n", rss_kb / 1024);

    if (t_full > t_raw * 1.10) {
        fprintf(stderr, "FAIL: decode throughput drop exceeds 10%%\n");
        fail = 1;
    }
    if (rss_kb < 0 || rss_kb > 128 * 1024) {
        fprintf(stderr, "FAIL: memory budget exceeded\n");
        fail = 1;
    }
    puts(fail ? "BENCH FAILED" : "BENCH PASSED");

    free(buf); free(src); free(dst);
    return fail;
}
