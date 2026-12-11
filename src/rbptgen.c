#include "rbptgen.h"
#include "rbpt.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

uint64_t rbpt_next_u64(uint64_t *state)
{
    uint64_t z = (*state += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

static int in_list(const uint64_t *list, size_t n, uint64_t v)
{
    /* 注入列表按升序给出，调用方保证顺序扫描，用游标二分即可；
       这里简单线性+二分混合：数据量小，直接二分。 */
    size_t lo = 0, hi = n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (list[mid] < v)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo < n && list[lo] == v;
}

static int in_u32_list(const uint64_t *list, size_t n, uint64_t v)
{
    return in_list(list, n, v);
}

void rbpt_gen_entry(const rbpt_gen_cfg *cfg, uint64_t idx, uint8_t out[16])
{
    uint64_t st = cfg->seed ^ (idx * 0x9E3779B97F4A7C15ull);
    uint64_t r1 = rbpt_next_u64(&st);
    uint64_t r2 = rbpt_next_u64(&st);

    uint32_t page_no = (uint32_t)(r1 % cfg->page_count);
    uint8_t action = (uint8_t)(r2 & 3u);
    uint16_t mutex_id = (uint16_t)((r2 >> 8) % RBPT_MUTEX_GROUPS);
    uint32_t param = (uint32_t)(r1 >> 32);

    /* 健康表：互斥组的 action 由组号决定，保证组内一致 */
    if (mutex_id != 0)
        action = (uint8_t)(mutex_id & 3u);

    memset(out, 0, 16);
    memcpy(out + 0, &page_no, 4);
    out[4] = action;
    memcpy(out + 5, &mutex_id, 2);
    memcpy(out + 8, &param, 4);

    const rbpt_corrupt_plan *cp = cfg->corrupt;
    if (!cp)
        return;

    if (cp->bad_page_cnt && in_list(cp->bad_page_idx, cp->bad_page_cnt, idx)) {
        uint32_t bad = cfg->page_count + (uint32_t)(r2 % 1024u);
        memcpy(out + 0, &bad, 4);
    }
    if (cp->mutex_cnt) {
        uint16_t mid;
        memcpy(&mid, out + 5, 2);
        if (mid != 0 && in_u32_list(cp->mutex_groups, cp->mutex_cnt, mid)) {
            /* 组内一半条目翻转 action，制造互斥冲突 */
            if ((idx & 1u) == 0)
                out[4] = (uint8_t)((mid & 3u) ^ 1u);
        }
    }
}

int rbpt_gen_file(const char *path, const rbpt_gen_cfg *cfg)
{
    FILE *fp = fopen(path, "wb");
    if (!fp)
        return -1;

    uint64_t declared = cfg->entry_count;
    uint64_t written = cfg->entry_count;
    if (cfg->corrupt && cfg->corrupt->trunc_declared)
        declared += cfg->corrupt->trunc_declared;

    rbpt_header_t hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic = RBPT_MAGIC;
    hdr.version = RBPT_VERSION;
    hdr.page_count = cfg->page_count;
    hdr.entry_count = (uint32_t)declared;
    hdr.header_crc = rbpt_crc32(&hdr, 16);
    if (fwrite(&hdr, 1, sizeof(hdr), fp) != sizeof(hdr)) {
        fclose(fp);
        return -2;
    }

    /* 分块生成，避免一次性分配 */
    enum { CHUNK = 1u << 20 }; /* 1M 条目 = 16 MiB */
    uint8_t *buf = (uint8_t *)malloc((size_t)CHUNK * RBPT_ENTRY_SIZE);
    if (!buf) {
        fclose(fp);
        return -3;
    }
    uint64_t idx = 0;
    while (idx < written) {
        uint64_t n = written - idx;
        if (n > CHUNK)
            n = CHUNK;
        for (uint64_t i = 0; i < n; i++)
            rbpt_gen_entry(cfg, idx + i, buf + i * RBPT_ENTRY_SIZE);
        if (fwrite(buf, RBPT_ENTRY_SIZE, (size_t)n, fp) != (size_t)n) {
            free(buf);
            fclose(fp);
            return -2;
        }
        idx += n;
    }
    free(buf);

    if (cfg->corrupt && cfg->corrupt->trunc_tail) {
        /* 追加半个条目，制造截断尾项 */
        uint8_t tail[7] = {0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03};
        if (fwrite(tail, 1, sizeof(tail), fp) != sizeof(tail)) {
            fclose(fp);
            return -2;
        }
    }
    if (fclose(fp) != 0)
        return -2;
    return 0;
}
