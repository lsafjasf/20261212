#include "rbpt.h"
#include "rbptgen.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;

#define CHECK(cond, msg) do { \
    if (!(cond)) { \
        printf("FAIL: %s:%d: %s\n", __FILE__, __LINE__, msg); \
        failures++; \
    } \
} while (0)

/* ---- 收集器 ---- */

typedef struct {
    uint64_t *idx;
    size_t n, cap;
} idx_vec;

static void vec_push(idx_vec *v, uint64_t x)
{
    if (v->n == v->cap) {
        v->cap = v->cap ? v->cap * 2 : 256;
        v->idx = realloc(v->idx, v->cap * sizeof(uint64_t));
    }
    v->idx[v->n++] = x;
}

typedef struct {
    idx_vec good;      /* 下发的健康条目序号 */
    idx_vec bad_page;
    idx_vec bad_mutex;
    idx_vec bad_trunc;
    int offset_ok;     /* 所有坏项 offset == 32 + idx*16 */
} collect_t;

static void on_entry_collect(const rbpt_entry_t *e, uint64_t idx, void *user)
{
    (void)e;
    collect_t *c = user;
    vec_push(&c->good, idx);
}

static void on_bad_collect(rbpt_bad_kind kind, uint64_t idx,
                           uint64_t offset, uint32_t detail, void *user)
{
    (void)detail;
    collect_t *c = user;
    if (offset != RBPT_HEADER_SIZE + idx * RBPT_ENTRY_SIZE &&
        kind != RBPT_BAD_TRUNC)
        c->offset_ok = 0;
    if (kind == RBPT_BAD_PAGE)
        vec_push(&c->bad_page, idx);
    else if (kind == RBPT_BAD_MUTEX)
        vec_push(&c->bad_mutex, idx);
    else
        vec_push(&c->bad_trunc, offset); /* 截断事件记录字节偏移 */
}

static int vec_contains(const idx_vec *v, uint64_t x)
{
    for (size_t i = 0; i < v->n; i++)
        if (v->idx[i] == x)
            return 1;
    return 0;
}

/* ---- 构造内存表 ---- */

static uint8_t *build_table(const rbpt_gen_cfg *cfg, size_t *out_len,
                            uint64_t declared_extra, size_t tail_bytes)
{
    uint64_t n = cfg->entry_count;
    size_t len = RBPT_HEADER_SIZE + (size_t)n * RBPT_ENTRY_SIZE + tail_bytes;
    uint8_t *buf = malloc(len);
    rbpt_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic = RBPT_MAGIC;
    hdr.version = RBPT_VERSION;
    hdr.page_count = cfg->page_count;
    hdr.entry_count = (uint32_t)(n + declared_extra);
    hdr.header_crc = rbpt_crc32(&hdr, 16);
    memcpy(buf, &hdr, sizeof(hdr));
    for (uint64_t i = 0; i < n; i++)
        rbpt_gen_entry(cfg, i, buf + RBPT_HEADER_SIZE + i * RBPT_ENTRY_SIZE);
    memset(buf + RBPT_HEADER_SIZE + (size_t)n * RBPT_ENTRY_SIZE, 0xAB,
           tail_bytes);
    *out_len = len;
    return buf;
}

/* ---- 用例 1：健康表 100% 解析、顺序下发、统计干净 ---- */

static void test_healthy(void)
{
    rbpt_gen_cfg cfg = { .seed = 42, .page_count = 4096,
                         .entry_count = 200000, .corrupt = NULL };
    size_t len;
    uint8_t *buf = build_table(&cfg, &len, 0, 0);

    collect_t c = {{0},{0},{0},{0},1};
    rbpt_stats_t st;
    int rc = rbpt_parse_buffer(buf, len, on_entry_collect, on_bad_collect,
                               &c, &st);
    CHECK(rc == 0, "healthy parse rc");
    CHECK(st.entries_total == 200000, "healthy total");
    CHECK(st.entries_good == 200000, "healthy good == total");
    CHECK(st.bad_page == 0 && st.bad_mutex == 0 && st.bad_trunc == 0,
          "healthy zero bad");
    CHECK(c.good.n == 200000, "healthy emitted count");
    CHECK(c.bad_page.n == 0 && c.bad_mutex.n == 0 && c.bad_trunc.n == 0,
          "healthy no bad events");

    /* 顺序与内容校验 */
    int order_ok = 1, content_ok = 1;
    for (size_t i = 0; i < c.good.n; i++) {
        if (c.good.idx[i] != i)
            order_ok = 0;
    }
    uint8_t expect[16];
    for (uint64_t i = 0; i < cfg.entry_count; i += 997) {
        rbpt_gen_entry(&cfg, i, expect);
        if (memcmp(expect, buf + RBPT_HEADER_SIZE + i * 16, 16) != 0)
            content_ok = 0;
    }
    CHECK(order_ok, "healthy in-order emit");
    CHECK(content_ok, "generator deterministic");
    free(buf);
    free(c.good.idx);
}

/* ---- 用例 2：失效页号逐条隔离，其余照常 ---- */

static void test_bad_page(void)
{
    uint64_t bad_idx[3] = {100, 50000, 199999};
    rbpt_corrupt_plan plan;
    memset(&plan, 0, sizeof(plan));
    plan.bad_page_idx = bad_idx;
    plan.bad_page_cnt = 3;

    rbpt_gen_cfg cfg = { .seed = 7, .page_count = 4096,
                         .entry_count = 200000, .corrupt = &plan };
    size_t len;
    uint8_t *buf = build_table(&cfg, &len, 0, 0);

    collect_t c = {{0},{0},{0},{0},1};
    rbpt_stats_t st;
    int rc = rbpt_parse_buffer(buf, len, on_entry_collect, on_bad_collect,
                               &c, &st);
    CHECK(rc == 0, "badpage parse rc");
    CHECK(st.bad_page == 3, "badpage count == 3");
    CHECK(st.entries_good == 200000 - 3, "badpage good == total-3");
    CHECK(c.bad_page.n == 3, "badpage events == 3");
    CHECK(c.offset_ok, "badpage offsets exact");
    for (int i = 0; i < 3; i++)
        CHECK(vec_contains(&c.bad_page, bad_idx[i]), "badpage idx located");
    for (int i = 0; i < 3; i++)
        CHECK(!vec_contains(&c.good, bad_idx[i]), "badpage not emitted");
    free(buf);
    free(c.good.idx); free(c.bad_page.idx);
}

/* ---- 用例 3：互斥冲突整组隔离、零下发、零误导 ---- */

static void test_mutex_conflict(void)
{
    uint64_t groups[2] = {7, 4099};
    rbpt_corrupt_plan plan;
    memset(&plan, 0, sizeof(plan));
    plan.mutex_groups = groups;
    plan.mutex_cnt = 2;

    rbpt_gen_cfg cfg = { .seed = 99, .page_count = 4096,
                         .entry_count = 300000, .corrupt = &plan };
    size_t len;
    uint8_t *buf = build_table(&cfg, &len, 0, 0);

    /* 独立重放（按规范实现的 oracle）：组内出现两种 action 即整组隔离 */
    static uint8_t group_action[RBPT_MUTEX_GROUPS];
    memset(group_action, 0, sizeof(group_action));
    uint8_t e[16];
    for (uint64_t i = 0; i < cfg.entry_count; i++) {
        rbpt_gen_entry(&cfg, i, e); /* 含损坏计划 */
        uint16_t mid;
        memcpy(&mid, e + 5, 2);
        if (mid == 0)
            continue;
        uint8_t act = (uint8_t)(e[4] + 1);
        if (group_action[mid] == 0)
            group_action[mid] = act;
        else if (group_action[mid] != 0xFF && group_action[mid] != act)
            group_action[mid] = 0xFF;
    }
    idx_vec expect = {0};
    for (uint64_t i = 0; i < cfg.entry_count; i++) {
        rbpt_gen_entry(&cfg, i, e);
        uint16_t mid;
        memcpy(&mid, e + 5, 2);
        if (mid != 0 && group_action[mid] == 0xFF)
            vec_push(&expect, i);
    }
    CHECK(expect.n > 0, "mutex groups non-empty");

    collect_t c = {{0},{0},{0},{0},1};
    rbpt_stats_t st;
    int rc = rbpt_parse_buffer(buf, len, on_entry_collect, on_bad_collect,
                               &c, &st);
    CHECK(rc == 0, "mutex parse rc");
    CHECK(st.bad_mutex == expect.n, "mutex isolated count exact");
    CHECK(c.bad_mutex.n == expect.n, "mutex events exact");
    CHECK(c.offset_ok, "mutex offsets exact");

    /* 每个期望序号都被定位，且一个不多 */
    int all_found = 1;
    for (size_t i = 0; i < expect.n; i++)
        if (!vec_contains(&c.bad_mutex, expect.idx[i]))
            all_found = 0;
    CHECK(all_found, "mutex all located");

    /* 零误导：冲突组条目绝不下发 */
    int zero_mislead = 1;
    for (size_t i = 0; i < expect.n; i++)
        if (vec_contains(&c.good, expect.idx[i]))
            zero_mislead = 0;
    CHECK(zero_mislead, "mutex zero emitted from conflicted groups");

    /* 非冲突组健康条目全部下发 */
    CHECK(st.entries_good == cfg.entry_count - expect.n,
          "mutex good == total - isolated");
    free(buf);
    free(expect.idx);
    free(c.good.idx); free(c.bad_mutex.idx);
}

/* ---- 用例 4：截断尾项定位，完整条目不受影响 ---- */

static void test_truncation(void)
{
    rbpt_gen_cfg cfg = { .seed = 5, .page_count = 4096,
                         .entry_count = 100000, .corrupt = NULL };
    size_t len;
    /* 声明多 5 条 + 尾部 7 个残缺字节 */
    uint8_t *buf = build_table(&cfg, &len, 5, 7);

    collect_t c = {{0},{0},{0},{0},1};
    rbpt_stats_t st;
    int rc = rbpt_parse_buffer(buf, len, on_entry_collect, on_bad_collect,
                               &c, &st);
    CHECK(rc == 0, "trunc parse rc");
    CHECK(st.entries_total == 100000, "trunc actual entries");
    CHECK(st.entries_good == 100000, "trunc all complete entries good");
    CHECK(st.declared_count == 100005, "trunc declared count");
    CHECK(st.bad_trunc == 2, "trunc two events (tail + missing)");
    CHECK(c.bad_trunc.n == 2, "trunc events reported");
    CHECK(c.good.n == 100000, "trunc emitted all complete");

    /* 截断偏移 = 32 + 100000*16（尾部残余起点） */
    CHECK(c.bad_trunc.idx[0] == 1600032, "trunc tail offset exact");
    free(buf);
    free(c.good.idx); free(c.bad_trunc.idx);
}

/* ---- 用例 5：坏头部致命错误，不解析任何条目 ---- */

static void test_bad_header(void)
{
    rbpt_gen_cfg cfg = { .seed = 1, .page_count = 64,
                         .entry_count = 100, .corrupt = NULL };
    size_t len;
    uint8_t *buf = build_table(&cfg, &len, 0, 0);

    rbpt_stats_t st;
    buf[0] ^= 0xFF; /* 坏 magic */
    CHECK(rbpt_parse_buffer(buf, len, NULL, NULL, NULL, &st) == -1,
          "bad magic rejected");
    buf[0] ^= 0xFF;
    buf[4] = 99; /* 坏版本 */
    CHECK(rbpt_parse_buffer(buf, len, NULL, NULL, NULL, &st) == -2,
          "bad version rejected");
    buf[4] = 1;
    buf[8] ^= 0x01; /* 破坏 CRC 覆盖区 */
    CHECK(rbpt_parse_buffer(buf, len, NULL, NULL, NULL, &st) == -3,
          "bad header crc rejected");
    CHECK(rbpt_parse_buffer(buf, 10, NULL, NULL, NULL, &st) == -1,
          "short buffer rejected");
    free(buf);
}

/* ---- 用例 6：文件路径与内存路径结果一致（含全部三类坏项） ---- */

static void test_file_consistency(void)
{
    uint64_t bad_page_idx[3] = {17, 500001, 999999};
    uint64_t mutex_groups[2] = {7, 4099};
    rbpt_corrupt_plan plan = {
        .bad_page_idx = bad_page_idx, .bad_page_cnt = 3,
        .mutex_groups = mutex_groups, .mutex_cnt = 2,
        .trunc_tail = 1, .trunc_declared = 5,
    };
    rbpt_gen_cfg cfg = { .seed = 1234, .page_count = 1u << 20,
                         .entry_count = 1000000, .corrupt = &plan };

    const char *path = "build/test_corrupt.rbpt";
    CHECK(rbpt_gen_file(path, &cfg) == 0, "gen corrupt file");

    collect_t c = {{0},{0},{0},{0},1};
    rbpt_stats_t st;
    int rc = rbpt_parse_file(path, on_entry_collect, on_bad_collect, &c, &st);
    CHECK(rc == 0, "file parse rc");

    /* 独立重放（规范 oracle）：页号错误优先，互斥组建模后整组隔离 */
    static uint8_t group_action[RBPT_MUTEX_GROUPS];
    memset(group_action, 0, sizeof(group_action));
    uint8_t e[16];
    uint64_t expect_page = 0;
    for (uint64_t i = 0; i < cfg.entry_count; i++) {
        rbpt_gen_entry(&cfg, i, e);
        uint32_t page_no;
        memcpy(&page_no, e, 4);
        if (page_no >= cfg.page_count) {
            expect_page++;
            continue;
        }
        uint16_t mid;
        memcpy(&mid, e + 5, 2);
        if (mid == 0)
            continue;
        uint8_t act = (uint8_t)(e[4] + 1);
        if (group_action[mid] == 0)
            group_action[mid] = act;
        else if (group_action[mid] != 0xFF && group_action[mid] != act)
            group_action[mid] = 0xFF;
    }
    uint64_t expect_mutex = 0;
    for (uint64_t i = 0; i < cfg.entry_count; i++) {
        rbpt_gen_entry(&cfg, i, e);
        uint32_t page_no;
        memcpy(&page_no, e, 4);
        if (page_no >= cfg.page_count)
            continue;
        uint16_t mid;
        memcpy(&mid, e + 5, 2);
        if (mid != 0 && group_action[mid] == 0xFF)
            expect_mutex++;
    }
    CHECK(st.bad_page == expect_page, "file bad_page count exact");
    CHECK(st.bad_mutex == expect_mutex, "file bad_mutex count exact");
    CHECK(st.bad_trunc == 2, "file trunc events");
    CHECK(st.entries_good == cfg.entry_count - expect_page - expect_mutex,
          "file good count exact");
    CHECK(st.entries_good + st.bad_page + st.bad_mutex == cfg.entry_count,
          "file no entry lost");
    CHECK(c.offset_ok, "file offsets exact");
    CHECK(st.declared_count == 1000005, "file declared count");

    /* 零误导校验：下发的健康条目里没有冲突互斥组 */
    int zero_mislead = 1;
    for (size_t i = 0; i < c.good.n; i++) {
        rbpt_gen_entry(&cfg, c.good.idx[i], e);
        uint16_t mid;
        memcpy(&mid, e + 5, 2);
        if (mid != 0 && group_action[mid] == 0xFF)
            zero_mislead = 0;
    }
    CHECK(zero_mislead, "file zero misleading entries");

    remove(path);
    free(c.good.idx); free(c.bad_page.idx);
    free(c.bad_mutex.idx); free(c.bad_trunc.idx);
}

int main(void)
{
    test_healthy();
    test_bad_page();
    test_mutex_conflict();
    test_truncation();
    test_bad_header();
    test_file_consistency();
    if (failures == 0) {
        printf("ALL TESTS PASSED\n");
        return 0;
    }
    printf("%d CHECK(S) FAILED\n", failures);
    return 1;
}
