#define _POSIX_C_SOURCE 199309L

#include "../src/rldc.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define REPS 25
#define FLOOR_RATIO 0.65
#define MEMORY_LIMIT_MIB 192.0

static double now_sec(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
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

static int cmp_double(const void *a, const void *b)
{
    double x = *(const double *)a, y = *(const double *)b;
    return (x > y) - (x < y);
}

/* Median timing is robust to scheduler and cache jitter, unlike the
 * single best sample which lets a lucky baseline inflate the ratio. */
static double median(double *samples, int count)
{
    qsort(samples, count, sizeof(double), cmp_double);
    return samples[count / 2];
}

/* Baseline: validation-free in-memory int64 traversal with the same
 * sink the decoder writes to. */
static double baseline_run(const int64_t *in, size_t n, int64_t *sink)
{
    double samples[REPS];
    for (int r = 0; r < REPS; r++) {
        double t0 = now_sec();
        for (size_t i = 0; i < n; i++)
            sink[i] = in[i];
        double t1 = now_sec();
        samples[r] = t1 - t0;
    }
    return median(samples, REPS);
}

static double decode_run(const uint8_t *buf, size_t len, int64_t *sink,
                         size_t cap)
{
    double samples[REPS];
    for (int r = 0; r < REPS; r++) {
        size_t got = 0;
        double t0 = now_sec();
        rldc_status s = rldc_decode(buf, len, sink, cap, &got, NULL);
        double t1 = now_sec();
        if (s != RLDC_OK) {
            fprintf(stderr, "decode failed: %s\n", rldc_strerror(s));
            exit(2);
        }
        samples[r] = t1 - t0;
    }
    return median(samples, REPS);
}

typedef enum {
    WL_LONG_RUN,
    WL_NEGATIVE_STEP,
    WL_BUCKET_CROSSING,
    WL_MIXED_DELTA
} workload_kind;

static int64_t *make_workload(workload_kind kind, size_t n)
{
    int64_t *a = malloc(n * sizeof(int64_t));
    uint64_t seed = 0x123456789abcdef0ull + n * 7 + kind;
    switch (kind) {
    case WL_LONG_RUN:
        for (size_t i = 0; i < n; i++)
            a[i] = 42424242;
        break;
    case WL_NEGATIVE_STEP:
        a[0] = 9000000000ll;
        for (size_t i = 1; i < n; i++)
            a[i] = a[i - 1] - 7;
        break;
    case WL_BUCKET_CROSSING:
        a[0] = 0;
        for (size_t i = 1; i < n; i++) {
            /* varying deltas inside each width band: bucket widening
             * opens a new block without forming a constant STEP.
             * Bands follow the real signed-width boundaries so each
             * block keeps its declared width. */
            int64_t d;
            if (i < n - 90000)
                d = 1 + (int64_t)(i % 60);        /* 1-byte main bucket */
            else if (i < n - 60000)
                d = 20000 + (int64_t)(i % 1000);  /* 2-byte bucket */
            else if (i < n - 30000)
                d = 1 + (int64_t)(i % 60);        /* back to 1-byte */
            else
                d = 1500000000ll + (int64_t)(i % 1000);
            a[i] = a[i - 1] + d;
        }
        break;
    case WL_MIXED_DELTA:
        a[0] = 1;
        for (size_t i = 1; i < n; i++) {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            /* odd modulus keeps deltas in [-65, 65] without zero, so
             * the stream stays inside the 1-byte delta bucket */
            a[i] = a[i - 1] + (int64_t)(seed % 131) - 65;
        }
        break;
    }
    return a;
}

struct result {
    const char *name;
    size_t count;
    size_t compressed_bytes;
    double decode_sec;
    double baseline_sec;
    int pass;
};

int main(int argc, char **argv)
{
    const char *out_path = (argc > 1) ? argv[1]
                                      : "artifacts/rldc-benchmark.json";

    static const struct {
        const char *name;
        workload_kind kind;
        size_t count;
    } wls[] = {
        { "long_run",       WL_LONG_RUN,       8000000 },
        { "negative_step",  WL_NEGATIVE_STEP,  6000000 },
        { "bucket_crossing",WL_BUCKET_CROSSING,4000000 },
        { "mixed_delta",    WL_MIXED_DELTA,    2000000 },
    };

    struct result rs[4];
    int all_pass = 1;

    for (int w = 0; w < 4; w++) {
        size_t n = wls[w].count;
        int64_t *in = make_workload(wls[w].kind, n);
        int64_t *sink = malloc(n * sizeof(int64_t));
        size_t cap = rldc_encode_bound(n);
        uint8_t *buf = malloc(cap);
        size_t enc_len = 0;
        rldc_stats st;
        if (rldc_encode(in, n, buf, cap, &enc_len, &st) != RLDC_OK) {
            fprintf(stderr, "encode failed for %s\n", wls[w].name);
            return 2;
        }

        double bsec = baseline_run(in, n, sink);
        double dsec = decode_run(buf, enc_len, sink, n);

        if (memcmp(in, sink, n * sizeof(int64_t)) != 0) {
            fprintf(stderr, "round-trip mismatch for %s\n", wls[w].name);
            return 2;
        }

        double ratio = bsec / dsec; /* decode speed relative to baseline */
        rs[w].name = wls[w].name;
        rs[w].count = n;
        rs[w].compressed_bytes = enc_len;
        rs[w].decode_sec = dsec;
        rs[w].baseline_sec = bsec;
        rs[w].pass = ratio >= FLOOR_RATIO;
        if (!rs[w].pass)
            all_pass = 0;

        printf("%-16s n=%8zu  enc=%10zu B  decode=%8.4fs  "
               "baseline=%8.4fs  ratio=%.3f  %s\n",
               wls[w].name, n, enc_len, dsec, bsec, ratio,
               rs[w].pass ? "PASS" : "FAIL");
        printf("  budgets: run=%llu step=%llu (neg=%llu) blocks=%llu "
               "crossings=%llu\n",
               (unsigned long long)st.run_records,
               (unsigned long long)st.step_records,
               (unsigned long long)st.step_negative,
               (unsigned long long)st.delta_blocks,
               (unsigned long long)st.bucket_crossings);

        free(in);
        free(sink);
        free(buf);
    }

    long hwm_kb = peak_rss_kb();
    double hwm_mib = hwm_kb > 0 ? hwm_kb / 1024.0 : -1.0;
    int mem_pass = hwm_mib > 0 && hwm_mib <= MEMORY_LIMIT_MIB;

    FILE *f = fopen(out_path, "w");
    if (!f) {
        perror("open benchmark output");
        return 2;
    }
    fprintf(f,
        "{\n"
        "  \"codec\": \"RDC1\",\n"
        "  \"baseline\": \"in-memory int64 traversal with same sink\",\n"
        "  \"performance_floor_ratio\": %.2f,\n"
        "  \"memory_limit_mib\": %.0f,\n"
        "  \"peak_rss_mib\": %.3f,\n"
        "  \"memory_pass\": %s,\n"
        "  \"performance_pass\": %s,\n"
        "  \"workloads\": [\n",
        FLOOR_RATIO, MEMORY_LIMIT_MIB, hwm_mib,
        mem_pass ? "true" : "false", all_pass ? "true" : "false");
    for (int w = 0; w < 4; w++) {
        double ratio = rs[w].baseline_sec / rs[w].decode_sec;
        fprintf(f,
            "    {\"name\":\"%s\",\"count\":%zu,\"compressed_bytes\":%zu,"
            "\"decode_median_seconds\":%.6f,\"baseline_median_seconds\":%.6f,"
            "\"decode_elements_per_second\":%.3f,"
            "\"baseline_elements_per_second\":%.3f,"
            "\"ratio_to_baseline\":%.6f,\"performance_pass\":%s}%s\n",
            rs[w].name, rs[w].count, rs[w].compressed_bytes,
            rs[w].decode_sec, rs[w].baseline_sec,
            rs[w].count / rs[w].decode_sec,
            rs[w].count / rs[w].baseline_sec, ratio,
            rs[w].pass ? "true" : "false", w == 3 ? "" : ",");
    }
    fprintf(f, "  ]\n}\n");
    fclose(f);

    printf("peak RSS: %.2f MiB (%s), wrote %s\n", hwm_mib,
           mem_pass ? "PASS" : "FAIL", out_path);
    return (all_pass && mem_pass) ? 0 : 1;
}
