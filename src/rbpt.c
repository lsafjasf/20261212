#include "rbpt.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ---------------- CRC32 (IEEE 802.3) ---------------- */

static uint32_t crc_table[256];
static int crc_table_ready = 0;

static void crc_table_init(void)
{
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++)
            c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        crc_table[i] = c;
    }
    crc_table_ready = 1;
}

uint32_t rbpt_crc32(const void *data, size_t len)
{
    if (!crc_table_ready)
        crc_table_init();
    const uint8_t *p = (const uint8_t *)data;
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; i++)
        c = crc_table[(c ^ p[i]) & 0xFF] ^ (c >> 8);
    return c ^ 0xFFFFFFFFu;
}

/* ---------------- 流式扫描器 ---------------- */

/* 互斥组状态：0 未见；1..4 首次 action+1；0xFF 已冲突（整组隔离） */
#define MUTEX_UNSEEN     0x00
#define MUTEX_CONFLICTED 0xFF

struct rbpt_scanner {
    uint32_t page_count;
    uint8_t *mutex_state;   /* RBPT_MUTEX_GROUPS 字节 */
    uint64_t model_index;   /* 第一遍已建模条目数 */
    uint64_t emit_index;    /* 第二遍已下发条目数 */
};

rbpt_scanner_t *rbpt_scanner_new(uint32_t page_count)
{
    rbpt_scanner_t *s = (rbpt_scanner_t *)calloc(1, sizeof(*s));
    if (!s)
        return NULL;
    s->mutex_state = (uint8_t *)calloc(RBPT_MUTEX_GROUPS, 1);
    if (!s->mutex_state) {
        free(s);
        return NULL;
    }
    s->page_count = page_count;
    return s;
}

void rbpt_scanner_free(rbpt_scanner_t *s)
{
    if (!s)
        return;
    free(s->mutex_state);
    free(s);
}

/* 第一遍：仅建模（页号校验 + 互斥组状态），不下发任何条目。 */
int rbpt_scanner_model(rbpt_scanner_t *s, const void *entries, size_t bytes)
{
    if (bytes % RBPT_ENTRY_SIZE != 0)
        return -1;
    const uint8_t *p = (const uint8_t *)entries;
    const uint8_t *end = p + bytes;
    const uint32_t pc = s->page_count;
    uint8_t *ms = s->mutex_state;

    for (; p < end; p += RBPT_ENTRY_SIZE) {
        uint32_t page_no;
        memcpy(&page_no, p, 4);
        if (page_no >= pc)
            continue; /* 失效页条目不参与互斥建模 */
        uint16_t mutex_id;
        memcpy(&mutex_id, p + 5, 2);
        if (mutex_id == 0)
            continue;
        uint8_t want = (uint8_t)(p[4] + 1);
        uint8_t st = ms[mutex_id];
        if (st == MUTEX_UNSEEN)
            ms[mutex_id] = want;
        else if (st != MUTEX_CONFLICTED && st != want)
            ms[mutex_id] = MUTEX_CONFLICTED;
        s->model_index++;
    }
    return 0;
}

/* 第二遍：健康条目下发，坏项逐条定位（序号 + 字节偏移）。 */
int rbpt_scanner_emit(rbpt_scanner_t *s, const void *entries, size_t bytes,
                      rbpt_on_entry_fn on_entry, rbpt_on_bad_fn on_bad,
                      void *user, rbpt_stats_t *stats)
{
    if (bytes % RBPT_ENTRY_SIZE != 0)
        return -1;
    const uint8_t *p = (const uint8_t *)entries;
    const uint8_t *end = p + bytes;
    const uint32_t pc = s->page_count;
    const uint8_t *ms = s->mutex_state;

    for (; p < end; p += RBPT_ENTRY_SIZE) {
        uint64_t idx = s->emit_index++;
        uint64_t offset = RBPT_HEADER_SIZE + idx * RBPT_ENTRY_SIZE;
        uint32_t page_no;
        memcpy(&page_no, p, 4);
        if (page_no >= pc) {
            if (stats)
                stats->bad_page++;
            if (on_bad)
                on_bad(RBPT_BAD_PAGE, idx, offset, page_no, user);
            continue;
        }
        uint16_t mutex_id;
        memcpy(&mutex_id, p + 5, 2);
        if (mutex_id != 0 && ms[mutex_id] == MUTEX_CONFLICTED) {
            if (stats)
                stats->bad_mutex++;
            if (on_bad)
                on_bad(RBPT_BAD_MUTEX, idx, offset, mutex_id, user);
            continue;
        }
        if (stats)
            stats->entries_good++;
        if (on_entry) {
            rbpt_entry_t e;
            memcpy(&e, p, sizeof(e));
            on_entry(&e, idx, user);
        }
    }
    return 0;
}

/* ---------------- 头部处理 ---------------- */

static int parse_header(const uint8_t *h, rbpt_header_t *out)
{
    uint32_t magic;
    memcpy(&magic, h, 4);
    if (magic != RBPT_MAGIC)
        return -1;
    uint16_t version;
    memcpy(&version, h + 4, 2);
    if (version != RBPT_VERSION)
        return -2;
    uint32_t crc;
    memcpy(&crc, h + 16, 4);
    if (crc != rbpt_crc32(h, 16))
        return -3;
    memcpy(out, h, sizeof(*out));
    return 0;
}

static void report_trunc(const rbpt_header_t *hdr, uint64_t actual,
                         size_t leftover, rbpt_on_bad_fn on_bad,
                         void *user, rbpt_stats_t *st)
{
    uint64_t base = RBPT_HEADER_SIZE + actual * RBPT_ENTRY_SIZE;
    if (leftover > 0) {
        st->bad_trunc++;
        if (on_bad)
            on_bad(RBPT_BAD_TRUNC, actual, base, (uint32_t)leftover, user);
    }
    if (hdr->entry_count > actual) {
        st->bad_trunc++;
        if (on_bad)
            on_bad(RBPT_BAD_TRUNC, actual, base + leftover,
                   (uint32_t)(hdr->entry_count - actual), user);
    }
}

int rbpt_parse_buffer(const void *buf, size_t len,
                      rbpt_on_entry_fn on_entry,
                      rbpt_on_bad_fn on_bad,
                      void *user,
                      rbpt_stats_t *stats)
{
    rbpt_stats_t st;
    memset(&st, 0, sizeof(st));
    if (len < RBPT_HEADER_SIZE)
        return -1;

    rbpt_header_t hdr;
    int rc = parse_header((const uint8_t *)buf, &hdr);
    if (rc != 0)
        return rc;

    size_t body = len - RBPT_HEADER_SIZE;
    uint64_t actual = body / RBPT_ENTRY_SIZE;
    size_t leftover = body % RBPT_ENTRY_SIZE;

    st.entries_total = actual;
    st.declared_count = hdr.entry_count;
    st.page_count = hdr.page_count;

    rbpt_scanner_t *sc = rbpt_scanner_new(hdr.page_count);
    if (!sc)
        return -4;
    const uint8_t *entries = (const uint8_t *)buf + RBPT_HEADER_SIZE;
    size_t ebytes = (size_t)actual * RBPT_ENTRY_SIZE;

    if (rbpt_scanner_model(sc, entries, ebytes) != 0 ||
        rbpt_scanner_emit(sc, entries, ebytes, on_entry, on_bad, user, &st) != 0) {
        rbpt_scanner_free(sc);
        return -4;
    }
    rbpt_scanner_free(sc);
    report_trunc(&hdr, actual, leftover, on_bad, user, &st);
    if (stats)
        *stats = st;
    return 0;
}

/* ---------------- 文件解析（两遍，常驻内存 O(1)） ---------------- */

#define RBPT_IO_CHUNK (8u * 1024u * 1024u)

static int read_full(FILE *fp, void *buf, size_t n)
{
    return fread(buf, 1, n, fp) == n ? 0 : -1;
}

int rbpt_parse_file(const char *path,
                    rbpt_on_entry_fn on_entry,
                    rbpt_on_bad_fn on_bad,
                    void *user,
                    rbpt_stats_t *stats)
{
    FILE *fp = fopen(path, "rb");
    if (!fp)
        return -10;

    uint8_t hdr_buf[RBPT_HEADER_SIZE];
    if (read_full(fp, hdr_buf, RBPT_HEADER_SIZE) != 0) {
        fclose(fp);
        return -1;
    }
    rbpt_header_t hdr;
    int rc = parse_header(hdr_buf, &hdr);
    if (rc != 0) {
        fclose(fp);
        return rc;
    }
    if (fseeko(fp, 0, SEEK_END) != 0) {
        fclose(fp);
        return -10;
    }
    off_t fsize = ftello(fp);
    if (fsize < (off_t)RBPT_HEADER_SIZE) {
        fclose(fp);
        return -1;
    }
    uint64_t body = (uint64_t)fsize - RBPT_HEADER_SIZE;
    uint64_t actual = body / RBPT_ENTRY_SIZE;
    size_t leftover = (size_t)(body % RBPT_ENTRY_SIZE);

    rbpt_stats_t st;
    memset(&st, 0, sizeof(st));
    st.entries_total = actual;
    st.declared_count = hdr.entry_count;
    st.page_count = hdr.page_count;

    rbpt_scanner_t *sc = rbpt_scanner_new(hdr.page_count);
    uint8_t *chunk = (uint8_t *)malloc(RBPT_IO_CHUNK);
    if (!sc || !chunk) {
        rbpt_scanner_free(sc);
        free(chunk);
        fclose(fp);
        return -4;
    }

    for (int pass = 0; pass < 2; pass++) {
        if (fseeko(fp, RBPT_HEADER_SIZE, SEEK_SET) != 0) {
            rbpt_scanner_free(sc);
            free(chunk);
            fclose(fp);
            return -10;
        }
        uint64_t remain = actual * RBPT_ENTRY_SIZE;
        while (remain > 0) {
            size_t want = remain > RBPT_IO_CHUNK ? RBPT_IO_CHUNK : (size_t)remain;
            want -= want % RBPT_ENTRY_SIZE;
            if (want == 0)
                break;
            if (read_full(fp, chunk, want) != 0) {
                rbpt_scanner_free(sc);
                free(chunk);
                fclose(fp);
                return -10;
            }
            int rc2 = (pass == 0)
                ? rbpt_scanner_model(sc, chunk, want)
                : rbpt_scanner_emit(sc, chunk, want, on_entry, on_bad, user, &st);
            if (rc2 != 0) {
                rbpt_scanner_free(sc);
                free(chunk);
                fclose(fp);
                return rc2;
            }
            remain -= want;
        }
    }

    report_trunc(&hdr, actual, leftover, on_bad, user, &st);

    rbpt_scanner_free(sc);
    free(chunk);
    fclose(fp);
    if (stats)
        *stats = st;
    return 0;
}
