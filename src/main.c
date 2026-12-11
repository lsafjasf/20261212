#include "rbpt.h"
#include "rbptgen.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <inttypes.h>

static double now_sec(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

static long peak_rss_kb(void)
{
    FILE *fp = fopen("/proc/self/status", "r");
    if (!fp)
        return -1;
    char line[256];
    long rss = -1;
    while (fgets(line, sizeof(line), fp)) {
        if (strncmp(line, "VmHWM:", 6) == 0) {
            rss = strtol(line + 6, NULL, 10);
            break;
        }
    }
    fclose(fp);
    return rss;
}

/* ---------------- check 回调 ---------------- */

typedef struct {
    uint64_t good;
    uint64_t shown;
    uint64_t limit;
} check_ctx;

static void on_bad_print(rbpt_bad_kind kind, uint64_t index,
                         uint64_t offset, uint32_t detail, void *user)
{
    check_ctx *c = (check_ctx *)user;
    if (c->shown++ >= c->limit)
        return;
    const char *name = kind == RBPT_BAD_PAGE ? "BAD_PAGE"
                     : kind == RBPT_BAD_MUTEX ? "BAD_MUTEX"
                     : "BAD_TRUNC";
    printf("  %-9s index=%" PRIu64 " offset=%" PRIu64 " detail=%u\n",
           name, index, offset, detail);
}

static void on_entry_count(const rbpt_entry_t *e, uint64_t idx, void *user)
{
    (void)e;
    (void)idx;
    ((check_ctx *)user)->good++;
}

/* ---------------- gen ---------------- */

static int cmd_gen(const char *path, uint64_t count, int corrupt,
                   uint64_t seed, uint32_t pages)
{
    rbpt_corrupt_plan plan;
    uint64_t bad_page_idx[3] = {count / 4, count / 2, count - 1};
    uint64_t mutex_groups[2] = {7, 4099};
    memset(&plan, 0, sizeof(plan));

    rbpt_gen_cfg cfg;
    cfg.seed = seed;
    cfg.page_count = pages;
    cfg.entry_count = count;
    cfg.corrupt = NULL;
    if (corrupt) {
        plan.bad_page_idx = bad_page_idx;
        plan.bad_page_cnt = 3;
        plan.mutex_groups = mutex_groups;
        plan.mutex_cnt = 2;
        plan.trunc_tail = 1;
        plan.trunc_declared = 5;
        cfg.corrupt = &plan;
    }
    double t0 = now_sec();
    int rc = rbpt_gen_file(path, &cfg);
    if (rc != 0) {
        fprintf(stderr, "gen failed: %d\n", rc);
        return 1;
    }
    printf("generated %s: entries=%" PRIu64 " corrupt=%d (%.2fs)\n",
           path, count, corrupt, now_sec() - t0);
    return 0;
}

/* ---------------- check ---------------- */

static int cmd_check(const char *path)
{
    check_ctx ctx = {0, 0, 32};
    rbpt_stats_t st;
    double t0 = now_sec();
    int rc = rbpt_parse_file(path, on_entry_count, on_bad_print, &ctx, &st);
    double dt = now_sec() - t0;
    if (rc != 0) {
        fprintf(stderr, "check failed: fatal header error %d\n", rc);
        return 1;
    }
    printf("file: %s\n", path);
    printf("  declared=%" PRIu64 " actual=%" PRIu64 " good=%" PRIu64 "\n",
           st.declared_count, st.entries_total, st.entries_good);
    printf("  bad_page=%" PRIu64 " bad_mutex=%" PRIu64 " bad_trunc=%" PRIu64 "\n",
           st.bad_page, st.bad_mutex, st.bad_trunc);
    printf("  emitted=%" PRIu64 " (%.3fs, peak_rss=%ld KB)\n",
           ctx.good, dt, peak_rss_kb());
    return 0;
}

/* ---------------- bench ---------------- */

/* 流式基准：确定性生成器分块产出，扫描器两遍处理，无磁盘 I/O。 */
static uint64_t bench_good;

static void bench_on_entry(const rbpt_entry_t *e, uint64_t idx, void *u)
{
    (void)e;
    (void)idx;
    (void)u;
    bench_good++;
}

static int cmd_bench(uint64_t count, uint32_t pages, int corrupt)
{
    enum { CHUNK = 1u << 20 }; /* 1M 条目/块 = 16 MiB */
    uint8_t *buf = malloc((size_t)CHUNK * RBPT_ENTRY_SIZE);
    if (!buf)
        return 1;

    uint64_t bad_page_idx[3] = {count / 4, count / 2, count - 1};
    uint64_t mutex_groups[2] = {7, 4099};
    rbpt_corrupt_plan plan = {
        .bad_page_idx = bad_page_idx, .bad_page_cnt = 3,
        .mutex_groups = mutex_groups, .mutex_cnt = 2,
    };
    rbpt_gen_cfg cfg = { .seed = 0xC0FFEE, .page_count = pages,
                         .entry_count = count,
                         .corrupt = corrupt ? &plan : NULL };
    rbpt_scanner_t *sc = rbpt_scanner_new(pages);
    if (!sc) {
        free(buf);
        return 1;
    }

    double t0 = now_sec();
    /* 第一遍：建模 */
    double gen_secs = 0.0;
    for (uint64_t base = 0; base < count; base += CHUNK) {
        uint64_t n = count - base < CHUNK ? count - base : CHUNK;
        double g0 = now_sec();
        for (uint64_t i = 0; i < n; i++)
            rbpt_gen_entry(&cfg, base + i, buf + i * RBPT_ENTRY_SIZE);
        gen_secs += now_sec() - g0;
        rbpt_scanner_model(sc, buf, (size_t)n * RBPT_ENTRY_SIZE);
    }
    double t1 = now_sec();
    /* 第二遍：下发 */
    rbpt_stats_t st;
    memset(&st, 0, sizeof(st));
    st.page_count = pages;
    st.declared_count = count;
    bench_good = 0;
    for (uint64_t base = 0; base < count; base += CHUNK) {
        uint64_t n = count - base < CHUNK ? count - base : CHUNK;
        double g0 = now_sec();
        for (uint64_t i = 0; i < n; i++)
            rbpt_gen_entry(&cfg, base + i, buf + i * RBPT_ENTRY_SIZE);
        gen_secs += now_sec() - g0;
        rbpt_scanner_emit(sc, buf, (size_t)n * RBPT_ENTRY_SIZE,
                          bench_on_entry, NULL, NULL, &st);
    }
    double t2 = now_sec();

    st.entries_total = count;
    printf("bench: entries=%" PRIu64 "\n", count);
    printf("  pass1(model)=%.3fs  pass2(emit)=%.3fs  total=%.3fs\n",
           t1 - t0, t2 - t1, t2 - t0);
    printf("  parse_only=%.3fs (excl. data generation %.3fs)\n",
           (t2 - t0) - gen_secs, gen_secs);
    printf("  throughput=%.1f M entries/s (parse only)\n",
           (double)count * 2.0 / ((t2 - t0) - gen_secs) / 1e6);
    printf("  good=%" PRIu64 " bad_page=%" PRIu64 " bad_mutex=%" PRIu64 "\n",
           st.entries_good, st.bad_page, st.bad_mutex);
    printf("  peak_rss=%ld KB (limit 393216 KB)\n", peak_rss_kb());

    rbpt_scanner_free(sc);
    free(buf);
    return 0;
}

int main(int argc, char **argv)
{
    if (argc < 2) {
        fprintf(stderr,
                "usage:\n"
                "  rbpt gen <file> <count> [--corrupt] [--seed N] [--pages N]\n"
                "  rbpt check <file>\n"
                "  rbpt bench <count> [--pages N] [--corrupt]\n");
        return 2;
    }
    if (strcmp(argv[1], "gen") == 0 && argc >= 4) {
        int corrupt = 0;
        uint64_t seed = 0xC0FFEE;
        uint32_t pages = 1u << 20;
        for (int i = 4; i < argc; i++) {
            if (strcmp(argv[i], "--corrupt") == 0)
                corrupt = 1;
            else if (strcmp(argv[i], "--seed") == 0 && i + 1 < argc)
                seed = strtoull(argv[++i], NULL, 0);
            else if (strcmp(argv[i], "--pages") == 0 && i + 1 < argc)
                pages = (uint32_t)strtoul(argv[++i], NULL, 0);
        }
        return cmd_gen(argv[2], strtoull(argv[3], NULL, 0), corrupt, seed, pages);
    }
    if (strcmp(argv[1], "check") == 0 && argc >= 3)
        return cmd_check(argv[2]);
    if (strcmp(argv[1], "bench") == 0 && argc >= 3) {
        uint32_t pages = 1u << 20;
        int corrupt = 0;
        for (int i = 3; i < argc; i++) {
            if (strcmp(argv[i], "--pages") == 0 && i + 1 < argc)
                pages = (uint32_t)strtoul(argv[++i], NULL, 0);
            else if (strcmp(argv[i], "--corrupt") == 0)
                corrupt = 1;
        }
        return cmd_bench(strtoull(argv[2], NULL, 0), pages, corrupt);
    }
    fprintf(stderr, "invalid arguments\n");
    return 2;
}
