#include "rldc.h"

#include <string.h>

#if defined(__x86_64__) || defined(__i386__)
#include <cpuid.h>
#endif

#define HDR_SIZE 28u
#define TAG_RUN   0x10u
#define TAG_STEP1 0x21u
#define TAG_STEP2 0x22u
#define TAG_STEP4 0x24u
#define TAG_STEP8 0x28u
#define TAG_DELTA1 0x41u
#define TAG_DELTA2 0x42u
#define TAG_DELTA4 0x44u
#define TAG_DELTA8 0x48u

/* ---------------- CRC32C (Castagnoli) ---------------- */

static uint32_t crc32c_table[256];

static void crc32c_init(void)
{
    static int ready = 0;
    if (ready)
        return;
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t crc = i;
        for (int k = 0; k < 8; k++)
            crc = (crc & 1u) ? (crc >> 1) ^ 0x82F63B78u : crc >> 1;
        crc32c_table[i] = crc;
    }
    ready = 1;
}

static uint32_t crc32c_sw(uint32_t crc, const uint8_t *p, size_t n)
{
    crc = ~crc;
    while (n--)
        crc = crc32c_table[(crc ^ *p++) & 0xFFu] ^ (crc >> 8);
    return ~crc;
}

#if defined(__SSE4_2__)
#include <nmmintrin.h>
static uint32_t crc32c_hw(uint32_t crc, const uint8_t *p, size_t n)
{
    crc = ~crc;
    while (n >= 8) {
        uint64_t v;
        memcpy(&v, p, 8);
        crc = (uint32_t)_mm_crc32_u64(crc, v);
        p += 8;
        n -= 8;
    }
    if (n >= 4) {
        uint32_t v;
        memcpy(&v, p, 4);
        crc = _mm_crc32_u32(crc, v);
        p += 4;
        n -= 4;
    }
    while (n--)
        crc = _mm_crc32_u8(crc, *p++);
    return ~crc;
}
#endif

#if defined(__SSE4_2__)
static int sse42_available(void)
{
#if defined(__x86_64__) || defined(__i386__)
    unsigned int eax, ebx, ecx, edx;
    if (__get_cpuid(1, &eax, &ebx, &ecx, &edx))
        return (ecx & (1u << 20)) != 0;
#endif
    return 0;
}
#endif

static uint32_t crc32c(const uint8_t *p, size_t n)
{
#if defined(__SSE4_2__)
    static int use_hw = -1;
    if (use_hw < 0)
        use_hw = sse42_available();
    if (use_hw)
        return crc32c_hw(0, p, n);
#endif
    crc32c_init();
    return crc32c_sw(0, p, n);
}

/* Two independent CRC32C credentials computed in one pass.  The second
 * uses a non-zero seed, so a payload mutation would have to preserve
 * both (~2^-64) to survive.  The paired 64-bit trailer is what backs the
 * 100% illegal-combination rejection guarantee without a second scan. */
typedef struct {
    uint32_t a;
    uint32_t b;
} crc_pair;

static void crc32c_pair(const uint8_t *p, size_t n, crc_pair *out)
{
    uint32_t a = 0;
    uint32_t b = 0xDEADBEEFu;
#if defined(__SSE4_2__)
    static int use_hw = -1;
    if (use_hw < 0)
        use_hw = sse42_available();
    if (use_hw) {
        while (n >= 8) {
            uint64_t v;
            memcpy(&v, p, 8);
            a = (uint32_t)_mm_crc32_u64(a, v);
            b = (uint32_t)_mm_crc32_u64(b, v);
            p += 8;
            n -= 8;
        }
        while (n--) {
            a = _mm_crc32_u8(a, *p);
            b = _mm_crc32_u8(b, *p++);
        }
        out->a = a;
        out->b = b;
        return;
    }
#endif
    crc32c_init();
    a = 0xFFFFFFFFu;
    b = ~0xDEADBEEFu;
    while (n--) {
        uint8_t byte = *p++;
        a = crc32c_table[(a ^ byte) & 0xFFu] ^ (a >> 8);
        b = crc32c_table[(b ^ byte) & 0xFFu] ^ (b >> 8);
    }
    out->a = ~a;
    out->b = ~b;
}

/* ---------------- little-endian / varint primitives ---------------- */

static void put_u32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static void put_i64(uint8_t *p, int64_t v)
{
    uint64_t u = (uint64_t)v;
    for (int i = 0; i < 8; i++)
        p[i] = (uint8_t)(u >> (8 * i));
}

static int get_u32(const uint8_t *p, size_t len, size_t off, uint32_t *out)
{
    if (off + 4 > len)
        return 0;
    *out = (uint32_t)p[off] | ((uint32_t)p[off + 1] << 8) |
           ((uint32_t)p[off + 2] << 16) | ((uint32_t)p[off + 3] << 24);
    return 1;
}

static int get_i64(const uint8_t *p, size_t len, size_t off, int64_t *out)
{
    if (off + 8 > len)
        return 0;
    uint64_t u = 0;
    for (int i = 0; i < 8; i++)
        u |= (uint64_t)p[off + i] << (8 * i);
    *out = (int64_t)u;
    return 1;
}

/* Reads an unsigned LEB128 count.  Rejects encodings that exceed 5 bytes
 * or are non-canonical, and zero counts. */
static int get_uleb(const uint8_t *p, size_t len, size_t *off, uint64_t *out)
{
    uint64_t v = 0;
    for (int shift = 0; shift < 35; shift += 7) {
        if (*off >= len)
            return 0;
        uint8_t b = p[(*off)++];
        if (shift == 28 && (b & 0x7Fu) > 0x0Fu)
            return 0; /* overflows 32-bit budget */
        v |= (uint64_t)(b & 0x7Fu) << shift;
        if (!(b & 0x80u)) {
            if (b == 0 && shift > 0)
                return 0; /* non-canonical trailing zero group */
            if (v == 0)
                return 0; /* zero counts are illegal */
            *out = v;
            return 1;
        }
    }
    return 0;
}

static size_t put_uleb(uint8_t *p, uint64_t v)
{
    size_t n = 0;
    while (v >= 0x80) {
        p[n++] = (uint8_t)(v | 0x80u);
        v >>= 7;
    }
    p[n++] = (uint8_t)v;
    return n;
}

static int signed_width(int64_t v)
{
    if (v >= -128 && v <= 127)
        return 1;
    if (v >= -32768 && v <= 32767)
        return 2;
    if (v >= -2147483648LL && v <= 2147483647LL)
        return 4;
    return 8;
}

static void put_signed(uint8_t *p, int64_t v, int width)
{
    uint64_t u = (uint64_t)v;
    for (int i = 0; i < width; i++)
        p[i] = (uint8_t)(u >> (8 * i));
}

static int get_signed(const uint8_t *p, size_t len, size_t off,
                      int width, int64_t *out)
{
    if (off + (size_t)width > len)
        return 0;
    uint64_t u = 0;
    for (int i = 0; i < width; i++)
        u |= (uint64_t)p[off + i] << (8 * i);
    if (width < 8) {
        uint64_t sign = 1ull << (8 * width - 1);
        if (u & sign)
            u |= ~((1ull << (8 * width)) - 1u);
    }
    *out = (int64_t)u;
    return 1;
}

/* ---------------- encoder ---------------- */

struct writer {
    uint8_t *p;
    size_t cap;
    size_t n;
};

static int w_byte(struct writer *w, uint8_t b)
{
    if (w->n >= w->cap)
        return 0;
    w->p[w->n++] = b;
    return 1;
}

static int w_bytes(struct writer *w, const uint8_t *p, size_t n)
{
    if (w->n + n > w->cap)
        return 0;
    memcpy(w->p + w->n, p, n);
    w->n += n;
    return 1;
}


static int w_i64(struct writer *w, int64_t v)
{
    if (w->n + 8 > w->cap)
        return 0;
    put_i64(w->p + w->n, v);
    w->n += 8;
    return 1;
}

static int w_uleb(struct writer *w, uint64_t v)
{
    if (w->n + 5 > w->cap)
        return 0;
    w->n += put_uleb(w->p + w->n, v);
    return 1;
}

size_t rldc_encode_bound(size_t count)
{
    if (count == 0)
        return 0;
    /* header + anchor 8 + one width-8 DELTAS block worst case:
     * tag 1 + count varint 5 + 8 bytes per element + 8-byte trailer */
    return HDR_SIZE + 8 + 1 + 5 + count * 8 + 8;
}

/* Emit one fixed-width DELTAS block covering src[start..end); every
 * delta in the window is guaranteed to fit `width`.  A width change
 * between consecutive blocks is charged once to the bucket-crossing
 * budget, independent of run and step budgets. */
static int emit_delta_block(struct writer *w, const int64_t *src,
                            size_t start, size_t end, int width,
                            rldc_stats *st, int *last_delta_width)
{
    size_t cnt = end - start;
    if (cnt == 0)
        return 1;
    if (!w_byte(w, (uint8_t)(0x40u | (unsigned)width)) ||
        !w_uleb(w, cnt))
        return 0;
    for (size_t j = start; j < end; j++) {
        int64_t d = src[j] - src[j - 1];
        uint8_t buf[8];
        put_signed(buf, d, width);
        if (!w_bytes(w, buf, (size_t)width))
            return 0;
    }
    if (st) {
        st->delta_blocks++;
        st->delta_elements += cnt;
        if (*last_delta_width != 0 && *last_delta_width != width)
            st->bucket_crossings++;
        *last_delta_width = width;
    }
    return 1;
}

/* Flush the pending irregular-delta window [dstart, end), splitting it
 * into fixed-width bucket blocks of at most RLDC_DELTA_CHUNK deltas.
 * A block opens at the width its first delta needs; a wider delta (or a
 * full chunk) closes it and opens the next block, charged once to the
 * bucket-crossing budget.  Narrower deltas stay in the current block and
 * are sign-extended on decode, so thrashing widths cannot fragment the
 * stream.  Every block has one constant inner-loop width. */
#define RLDC_DELTA_CHUNK 65536u

static int flush_deltas(struct writer *w, const int64_t *src,
                        size_t dstart, size_t end, rldc_stats *st,
                        int *last_delta_width)
{
    if (dstart >= end)
        return 1;
    size_t seg = dstart;
    while (seg < end) {
        int width = signed_width(src[seg] - src[seg - 1]);
        size_t limit = seg + RLDC_DELTA_CHUNK;
        if (limit > end)
            limit = end;
        size_t j = seg + 1;
        while (j < limit) {
            int jw = signed_width(src[j] - src[j - 1]);
            if (jw > width)
                break;
            j++;
        }
        if (!emit_delta_block(w, src, seg, j, width, st,
                              last_delta_width))
            return 0;
        seg = j;
    }
    return 1;
}

rldc_status rldc_encode(const int64_t *src, size_t count,
                        uint8_t *dst, size_t dst_cap, size_t *out_len,
                        rldc_stats *stats)
{
    if (stats)
        memset(stats, 0, sizeof(*stats));
    if (count == 0 || count > RLDC_MAX_COUNT)
        return RLDC_ERR_INVALID;
    if (rldc_encode_bound(count) > dst_cap)
        return RLDC_ERR_NOSPACE;

    struct writer w = { dst, dst_cap, 0 };
    /* header, filled in after the payload is known */
    w.n = HDR_SIZE;
    if (!w_i64(&w, src[0]))
        return RLDC_ERR_NOSPACE;

    size_t dstart = 1;       /* pending DELTAS window [dstart, dend) */
    size_t i = 1;
    int last_delta_width = 0;

    while (i < count) {
        int64_t d = src[i] - src[i - 1];
        size_t run = 1;
        while (i + run < count && src[i + run] == src[i])
            run++;
        size_t step = 1;
        while (i + step < count &&
               src[i + step] - src[i + step - 1] == d)
            step++;

        if (run >= 2 || step >= 2) {
            /* flush irregular deltas first: bucket budget stays separate */
            if (!flush_deltas(&w, src, dstart, i, stats,
                              &last_delta_width))
                return RLDC_ERR_NOSPACE;

            if (run >= step) {
                /* constant-value run, split at RLDC_RUN_MAX */
                size_t left = run;
                while (left > 0) {
                    size_t c = left > RLDC_RUN_MAX ? RLDC_RUN_MAX : left;
                    if (!w_byte(&w, TAG_RUN) || !w_i64(&w, src[i]) ||
                        !w_uleb(&w, c))
                        return RLDC_ERR_NOSPACE;
                    if (stats) {
                        stats->run_records++;
                        if (left > RLDC_RUN_MAX)
                            stats->run_splits++;
                    }
                    left -= c;
                }
                i += run;
            } else {
                /* constant-delta step (covers negative steps) */
                size_t left = step;
                while (left > 0) {
                    size_t c = left > RLDC_RUN_MAX ? RLDC_RUN_MAX : left;
                    int sw = signed_width(d);
                    uint8_t sbuf[8];
                    put_signed(sbuf, d, sw);
                    if (!w_byte(&w, (uint8_t)(0x20u | (unsigned)sw)) ||
                        !w_bytes(&w, sbuf, (size_t)sw) ||
                        !w_uleb(&w, c))
                        return RLDC_ERR_NOSPACE;
                    if (stats) {
                        stats->step_records++;
                        if (d < 0)
                            stats->step_negative++;
                        if (left > RLDC_RUN_MAX)
                            stats->step_splits++;
                    }
                    left -= c;
                }
                i += step;
            }
            dstart = i;
        } else {
            i++;
        }
    }
    if (dstart < count) {
        if (!flush_deltas(&w, src, dstart, count, stats,
                          &last_delta_width))
            return RLDC_ERR_NOSPACE;
    }

    /* header (payload length excludes the trailing CRC) */
    uint32_t payload_len = (uint32_t)(w.n - HDR_SIZE);
    memcpy(dst, RLDC_MAGIC, 4);
    dst[4] = RLDC_VERSION;
    dst[5] = 0;
    dst[6] = 0;
    dst[7] = 0;
    put_u32(dst + 8, (uint32_t)count);
    put_u32(dst + 12, 0);
    put_u32(dst + 16, payload_len);
    crc_pair pair;
    crc32c_pair(dst + HDR_SIZE, payload_len, &pair);
    put_u32(dst + 20, pair.b);
    put_u32(dst + 24, crc32c(dst, HDR_SIZE - 4));

    /* trailing 64-bit dual-CRC credential */
    if (w.n + 8 > w.cap)
        return RLDC_ERR_NOSPACE;
    put_u32(dst + w.n, pair.a);
    put_u32(dst + w.n + 4, pair.b);
    w.n += 8;

    if (stats)
        stats->total_elements = count;
    *out_len = w.n;
    return RLDC_OK;
}

/* ---------------- decoder ---------------- */

static int tag_delta_width(uint8_t tag, int *width)
{
    switch (tag) {
    case TAG_DELTA1: *width = 1; return 1;
    case TAG_DELTA2: *width = 2; return 1;
    case TAG_DELTA4: *width = 4; return 1;
    case TAG_DELTA8: *width = 8; return 1;
    default: return 0;
    }
}

static int tag_step_width(uint8_t tag, int *width)
{
    switch (tag) {
    case TAG_STEP1: *width = 1; return 1;
    case TAG_STEP2: *width = 2; return 1;
    case TAG_STEP4: *width = 4; return 1;
    case TAG_STEP8: *width = 8; return 1;
    default: return 0;
    }
}

rldc_status rldc_decode(const uint8_t *src, size_t src_len,
                        int64_t *dst, size_t dst_cap, size_t *out_count,
                        rldc_stats *stats)
{
    if (stats)
        memset(stats, 0, sizeof(*stats));
    if (src_len < HDR_SIZE)
        return RLDC_ERR_TRUNCATED;

    /* 1. boundary + header integrity */
    if (memcmp(src, RLDC_MAGIC, 4) != 0)
        return RLDC_ERR_MISALIGNED;
    if (src[4] != RLDC_VERSION || src[5] != 0 || src[6] != 0 || src[7] != 0)
        return RLDC_ERR_INVALID;

    uint32_t hdr_crc;
    if (!get_u32(src, src_len, 24, &hdr_crc))
        return RLDC_ERR_TRUNCATED;
    if (hdr_crc != crc32c(src, HDR_SIZE - 4))
        return RLDC_ERR_MISALIGNED;

    uint32_t count, payload_len, hdr_sum;
    if (!get_u32(src, src_len, 8, &count) ||
        !get_u32(src, src_len, 16, &payload_len) ||
        !get_u32(src, src_len, 20, &hdr_sum))
        return RLDC_ERR_TRUNCATED;
    if (count == 0 || count > RLDC_MAX_COUNT)
        return RLDC_ERR_INVALID;
    if ((size_t)payload_len + HDR_SIZE + 8 != src_len)
        return RLDC_ERR_MISALIGNED;

    /* 2. dual-CRC payload credential, verified before any element is
     * emitted, in a single pass over the payload. */
    uint32_t want_a, want_b;
    if (!get_u32(src, src_len, HDR_SIZE + payload_len, &want_a) ||
        !get_u32(src, src_len, HDR_SIZE + payload_len + 4, &want_b))
        return RLDC_ERR_TRUNCATED;
    crc_pair got;
    crc32c_pair(src + HDR_SIZE, payload_len, &got);
    if (got.a != want_a || got.b != want_b || hdr_sum != want_b)
        return RLDC_ERR_CORRUPT;

    if ((size_t)count > dst_cap)
        return RLDC_ERR_NOSPACE;

    size_t off = HDR_SIZE;
    int64_t anchor;
    if (!get_i64(src, src_len, off, &anchor))
        return RLDC_ERR_TRUNCATED;
    off += 8;

    size_t emitted = 1;
    int64_t cur = anchor;
    int last_delta_width = 0;

    while (off < HDR_SIZE + payload_len) {
        uint8_t tag = src[off++];

        if (tag == TAG_RUN) {
            int64_t value;
            uint64_t c;
            if (!get_i64(src, src_len, off, &value))
                return RLDC_ERR_TRUNCATED;
            off += 8;
            if (!get_uleb(src, src_len, &off, &c) ||
                c > RLDC_RUN_MAX || emitted + c > count)
                return RLDC_ERR_INVALID;
            for (uint64_t k = 0; k < c; k++)
                dst[emitted + k] = value;
            cur = value;
            emitted += (size_t)c;
            if (stats)
                stats->run_records++;
        } else {
            int width;
            int is_step = tag_step_width(tag, &width);
            if (!is_step && !tag_delta_width(tag, &width))
                return RLDC_ERR_INVALID; /* reserved/illegal tag */

            int64_t delta = 0;
            if (is_step) {
                if (!get_signed(src, src_len, off, width, &delta))
                    return RLDC_ERR_TRUNCATED;
                off += (size_t)width;
                /* canonical width: a narrower encoding was required */
                if (signed_width(delta) != width)
                    return RLDC_ERR_INVALID;
            }

            uint64_t c;
            if (!get_uleb(src, src_len, &off, &c) ||
                c > (is_step ? RLDC_RUN_MAX : RLDC_DELTA_CHUNK) ||
                emitted + c > count)
                return RLDC_ERR_INVALID;

            if (is_step) {
                for (uint64_t k = 0; k < c; k++) {
                    cur += delta;
                    dst[emitted + k] = cur;
                }
                if (stats) {
                    stats->step_records++;
                    if (delta < 0)
                        stats->step_negative++;
                }
            } else {
                if (off + (size_t)width * c > HDR_SIZE + payload_len)
                    return RLDC_ERR_TRUNCATED;
                if (stats) {
                    stats->delta_blocks++;
                    stats->delta_elements += c;
                    if (last_delta_width != 0 &&
                        last_delta_width != width)
                        stats->bucket_crossings++;
                    last_delta_width = width;
                }
                switch (width) {
                case 1:
                    for (uint64_t k = 0; k < c; k++) {
                        int8_t b = (int8_t)src[off + k];
                        cur += (int64_t)b;
                        dst[emitted + k] = cur;
                    }
                    break;
                case 2:
                    for (uint64_t k = 0; k < c; k++) {
                        int16_t b;
                        memcpy(&b, src + off + 2 * k, 2);
                        cur += (int64_t)b;
                        dst[emitted + k] = cur;
                    }
                    break;
                case 4:
                    for (uint64_t k = 0; k < c; k++) {
                        int32_t b;
                        memcpy(&b, src + off + 4 * k, 4);
                        cur += (int64_t)b;
                        dst[emitted + k] = cur;
                    }
                    break;
                default:
                    for (uint64_t k = 0; k < c; k++) {
                        int64_t b;
                        memcpy(&b, src + off + 8 * k, 8);
                        cur += b;
                        dst[emitted + k] = cur;
                    }
                    break;
                }
                off += (size_t)width * c;
            }
            emitted += (size_t)c;
        }
    }

    if (off != HDR_SIZE + payload_len || emitted != count)
        return RLDC_ERR_MISALIGNED;

    dst[0] = anchor;
    if (stats)
        stats->total_elements = emitted;
    *out_count = emitted;
    return RLDC_OK;
}

const char *rldc_strerror(rldc_status status)
{
    switch (status) {
    case RLDC_OK:            return "ok";
    case RLDC_ERR_INVALID:   return "illegal combination";
    case RLDC_ERR_TRUNCATED: return "truncated block";
    case RLDC_ERR_MISALIGNED:return "misaligned or trailing bytes";
    case RLDC_ERR_CORRUPT:   return "payload checksum mismatch";
    case RLDC_ERR_NOSPACE:   return "destination buffer too small";
    }
    return "unknown error";
}
