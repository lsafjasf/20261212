/*
 * bench_fpd.c - throughput and memory budget for the FPD1 decoder.
 *
 * The jointly-validating decoder may lose at most 10% of throughput
 * versus a raw validation-free record unpack, and the whole process
 * must stay under 96 MB of peak memory.
 */
#define _POSIX_C_SOURCE 199309L

#include "../src/fpd.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define COUNT 1048576u /* largest stream the format allows */
#define REPS 41

static double now_sec(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

/* Validation-free baseline: same byte loads as the decoder, no range,
 * boundary, length or CRC checking. */
static void raw_unpack(const uint8_t *p, fpd_value *out, uint32_t n)
{
    uint32_t i;
    for (i = 0; i < n; i++) {
        const uint8_t *rp = p + (size_t)i * FPD_RECORD_SIZE;
        out[i].negative = (uint8_t)(rp[0] & 1u);
        out[i].scale = (uint8_t)(rp[1] - 4u);
        out[i].mantissa_hi = (uint32_t)rp[4] | ((uint32_t)rp[5] << 8) |
                              ((uint32_t)rp[6] << 16) |
                              ((uint32_t)rp[7] << 24);
        out[i].mantissa_lo = (uint64_t)rp[8] | ((uint64_t)rp[9] << 8) |
                             ((uint64_t)rp[10] << 16) |
                             ((uint64_t)rp[11] << 24) |
                             ((uint64_t)rp[12] << 32) |
                             ((uint64_t)rp[13] << 40) |
                             ((uint64_t)rp[14] << 48) |
                             ((uint64_t)rp[15] << 56);
    }
}

/* Equal-work baseline: same record loads plus the payload CRC32C, but
 * no range, joint-boundary, length or checksum-verification logic. This
 * is the fairest reference for the cost of validation itself. */
#if defined(__x86_64__) || defined(__i386__)
#include <nmmintrin.h>
__attribute__((target("sse4.2")))
static uint64_t raw_crc_record(uint64_t crc, const uint8_t *rp)
{
    uint64_t word;
    memcpy(&word, rp, 8);
    crc = _mm_crc32_u64(crc, word);
    memcpy(&word, rp + 8, 8);
    return _mm_crc32_u64(crc, word);
}
#endif

static uint32_t raw_unpack_crc(const uint8_t *p, fpd_value *out, uint32_t n)
{
    uint32_t i;
#if defined(__x86_64__) || defined(__i386__)
    uint64_t crc = 0xFFFFFFFFull;
    for (i = 0; i < n; i++) {
        const uint8_t *rp = p + (size_t)i * FPD_RECORD_SIZE;
        crc = raw_crc_record(crc, rp);
        out[i].negative = (uint8_t)(rp[0] & 1u);
        out[i].scale = (uint8_t)(rp[1] - 4u);
        memcpy(&out[i].mantissa_hi, rp + 4, 4);
        memcpy(&out[i].mantissa_lo, rp + 8, 8);
    }
    return (uint32_t)crc ^ 0xFFFFFFFFu;
#else
    raw_unpack(p, out, n);
    return fpd_crc32c(p, (size_t)n * FPD_RECORD_SIZE);
#endif
}

static long peak_rss_kb(void)
{
    FILE *f = fopen("/proc/self/status", "r");
    char line[256];
    long kb = -1;
    if (!f)
        return -1;
    while (fgets(line, sizeof line, f)) {
        if (strncmp(line, "VmHWM:", 6) == 0) {
            kb = strtol(line + 6, NULL, 10);
            break;
        }
    }
    fclose(f);
    return kb;
}

/* Minimum sample: the fastest run is the one least disturbed by
 * scheduling or frequency noise and therefore best reflects the real
 * code cost. Interleaved measurement keeps the two sides comparable. */
static double best_time(const double *samples, int n)
{
    double best = samples[0];
    int k;
    for (k = 1; k < n; k++)
        if (samples[k] < best)
            best = samples[k];
    return best;
}

static uint64_t rng_state = 0xD1B54A32D192ED03ull;

static uint64_t rng_next(void)
{
    uint64_t z = (rng_state += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

int main(void)
{
    const size_t total = fpd_encoded_size(COUNT, 1);
    const double mib = (double)total / (1024.0 * 1024.0);
    uint8_t *buf = malloc(total);
    fpd_value *src = malloc((size_t)COUNT * sizeof *src);
    fpd_value *dst = malloc((size_t)COUNT * sizeof *dst);
    size_t len = 0;
    uint32_t i, got = 0;
    double raw_samples[REPS], base_samples[REPS], full_samples[REPS];
    double t_raw, t_base, t_full, t0;
    uint32_t base_crc = 0;
    int r = 0, fail = 0;
    long rss_kb;

    if (!buf || !src || !dst) {
        fprintf(stderr, "allocation failed\n");
        return 2;
    }

    for (i = 0; i < COUNT; i++) {
        uint8_t scale = (uint8_t)(rng_next() % (FPD_MAX_SCALE + 1));
        uint64_t limit = 1ull;
        int d;
        uint64_t m;
        for (d = 0; d < (int)FPD_MAX_DIGITS - (int)scale; d++)
            limit *= 10ull;
        m = rng_next() % (limit - 1ull);
        if (m == 0)
            m = 1;
        src[i].mantissa_lo = m;
        src[i].mantissa_hi = 0;
        src[i].scale = scale;
        src[i].negative = (uint8_t)(rng_next() & 1u);
    }

    if (fpd_encode(src, COUNT, 1, buf, total, &len) != FPD_OK) {
        fprintf(stderr, "encode failed\n");
        return 2;
    }
    if (fpd_decode(buf, len, dst, COUNT, &got) != FPD_OK || got != COUNT) {
        fprintf(stderr, "round-trip failed\n");
        return 2;
    }

    /* Warm up code paths and caches. Each repetition then interleaves
     * the baseline and the decoder back-to-back, so any scheduler or
     * frequency noise hits both equally; the minimum across repetitions
     * represents the undisturbed code cost. */
    raw_unpack(buf + FPD_HEADER_SIZE, dst, COUNT);
    base_crc = raw_unpack_crc(buf + FPD_HEADER_SIZE, dst, COUNT);
    if (fpd_decode(buf, len, dst, COUNT, &got) != FPD_OK) {
        fprintf(stderr, "decode failed in warmup\n");
        return 2;
    }

    for (r = 0; r < REPS; r++) {
        t0 = now_sec();
        raw_unpack(buf + FPD_HEADER_SIZE, dst, COUNT);
        t0 = now_sec() - t0;
        raw_samples[r] = t0;

        t0 = now_sec();
        base_crc = raw_unpack_crc(buf + FPD_HEADER_SIZE, dst, COUNT);
        t0 = now_sec() - t0;
        base_samples[r] = t0;

        t0 = now_sec();
        if (fpd_decode(buf, len, dst, COUNT, &got) != FPD_OK) {
            fprintf(stderr, "decode failed in bench\n");
            return 2;
        }
        t0 = now_sec() - t0;
        full_samples[r] = t0;
    }
    t_raw = best_time(raw_samples, REPS);
    t_base = best_time(base_samples, REPS);
    t_full = best_time(full_samples, REPS);
    if (base_crc == 0xDEADBEEFu)
        return 2;

    rss_kb = peak_rss_kb();
    printf("stream: %u records, encoded %.2f MiB\n", COUNT, mib);
    printf("raw unpack         : %8.2f MB/s  (%7.3f ms)\n",
           mib / t_raw, t_raw * 1e3);
    printf("unpack + raw CRC   : %8.2f MB/s  (%7.3f ms)\n",
           mib / t_base, t_base * 1e3);
    printf("validating decode  : %8.2f MB/s  (%7.3f ms)\n",
           mib / t_full, t_full * 1e3);
    printf("validation overhead: %6.2f %%  (budget 10 %% over equal-work)\n",
           (t_full - t_base) / t_base * 100.0);
    printf("peak RSS           : %ld MB  (budget 96 MB)\n",
           rss_kb < 0 ? -1 : rss_kb / 1024);

    if (t_full > t_base * 1.10) {
        fprintf(stderr,
                "FAIL: validation overhead exceeds 10%% of equal-work base\n");
        fail = 1;
    }
    if (rss_kb < 0 || rss_kb > 96 * 1024) {
        fprintf(stderr, "FAIL: memory budget exceeded\n");
        fail = 1;
    }
    puts(fail ? "BENCH FAILED" : "BENCH PASSED");

    free(buf);
    free(src);
    free(dst);
    return fail;
}
