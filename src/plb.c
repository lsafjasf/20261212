#include "plb.h"

#include <string.h>

#if defined(__x86_64__) && defined(__GNUC__)
#define PLB_HAVE_SSE42 1
#include <nmmintrin.h>
#endif

/* ------------------------------------------------------------------ */
/* CRC32C (Castagnoli, reflected). Hardware-accelerated on SSE4.2     */
/* with a portable table-driven fallback; identical results either way */
/* ------------------------------------------------------------------ */

#define PLB_CRC32C_POLY 0x82F63B78u

static uint32_t crc32c_table[256];
static int crc32c_ready = 0;

static void crc32c_init(void)
{
    uint32_t i, k, c;
    if (crc32c_ready)
        return;
    for (i = 0; i < 256; i++) {
        c = i;
        for (k = 0; k < 8; k++)
            c = (c & 1u) ? (PLB_CRC32C_POLY ^ (c >> 1)) : (c >> 1);
        crc32c_table[i] = c;
    }
    crc32c_ready = 1;
}

static uint32_t crc32c_sw(uint32_t crc, const uint8_t *data, size_t len)
{
    size_t i;
    crc32c_init();
    crc = ~crc;
    for (i = 0; i < len; i++)
        crc = crc32c_table[(crc ^ data[i]) & 0xFFu] ^ (crc >> 8);
    return ~crc;
}

#if PLB_HAVE_SSE42
__attribute__((target("sse4.2")))
static uint32_t crc32c_hw(uint32_t crc, const uint8_t *data, size_t len)
{
    size_t i = 0;
    crc = ~crc;
    while (len - i >= 8) {
        uint64_t v;
        memcpy(&v, data + i, 8);
        crc = (uint32_t)_mm_crc32_u64(crc, v);
        i += 8;
    }
    while (i < len) {
        crc = _mm_crc32_u8(crc, data[i]);
        i++;
    }
    return ~crc;
}

static int plb_cpu_has_sse42(void)
{
    static int cached = -1;
    if (cached < 0)
        cached = __builtin_cpu_supports("sse4.2") ? 1 : 0;
    return cached;
}
#endif

static uint32_t plb_crc32c(uint32_t crc, const uint8_t *data, size_t len)
{
#if PLB_HAVE_SSE42
    if (plb_cpu_has_sse42())
        return crc32c_hw(crc, data, len);
#endif
    return crc32c_sw(crc, data, len);
}

/* ------------------------------------------------------------------ */
/* Little-endian helpers                                              */
/* ------------------------------------------------------------------ */

static void put_u32le(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v);
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static uint32_t get_u32le(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

/* ------------------------------------------------------------------ */
/* Field validation (joint check of count, width, dim, flags)         */
/* ------------------------------------------------------------------ */

static int plb_width_valid(uint8_t width)
{
    return width == 1u || width == 2u || width == 4u || width == 8u;
}

static int plb_fields_valid(uint8_t dim, uint8_t width, uint32_t count)
{
    if (!plb_width_valid(width))
        return 0;
    if (dim != 2u && dim != 3u)
        return 0;
    if (count == 0u || count > PLB_MAX_POINTS)
        return 0;
    return 1;
}

size_t plb_encoded_size(uint8_t dim, uint8_t width, uint32_t count)
{
    uint64_t payload;
    if (!plb_fields_valid(dim, width, count))
        return 0;
    payload = (uint64_t)count * (uint64_t)dim * (uint64_t)width;
    if (payload > (uint64_t)SIZE_MAX - PLB_HEADER_SIZE - PLB_TRAILER_SIZE)
        return 0;
    return (size_t)payload + PLB_HEADER_SIZE + PLB_TRAILER_SIZE;
}

const char *plb_status_str(plb_status st)
{
    switch (st) {
    case PLB_OK:             return "ok";
    case PLB_ERR_TRUNCATED:  return "truncated";
    case PLB_ERR_MISALIGNED: return "misaligned";
    case PLB_ERR_INVALID:    return "invalid";
    case PLB_ERR_CORRUPT:    return "corrupt";
    case PLB_ERR_ARG:        return "arg";
    default:                 return "unknown";
    }
}

/* ------------------------------------------------------------------ */
/* Encoder                                                            */
/* ------------------------------------------------------------------ */

plb_status plb_encode(uint8_t *buf, size_t cap, size_t *out_len,
                      const int64_t *pts, uint32_t count,
                      uint8_t dim, uint8_t width, uint8_t closed)
{
    size_t total, payload, i, ncomp;
    uint8_t *p;

    if (buf == NULL || pts == NULL || out_len == NULL)
        return PLB_ERR_ARG;
    if (closed > 1u)
        return PLB_ERR_INVALID;
    total = plb_encoded_size(dim, width, count);
    if (total == 0)
        return PLB_ERR_INVALID;
    if (cap < total)
        return PLB_ERR_ARG;

    payload = total - PLB_HEADER_SIZE - PLB_TRAILER_SIZE;
    ncomp = (size_t)count * dim;

    memcpy(buf, "PLB1", 4);
    buf[4] = PLB_VERSION;
    buf[5] = (uint8_t)(closed & 1u);
    buf[6] = dim;
    buf[7] = width;
    put_u32le(buf + 8, count);
    put_u32le(buf + 12, plb_crc32c(0, buf, 12));

    p = buf + PLB_HEADER_SIZE;
    for (i = 0; i < ncomp; i++) {
        uint64_t v = (uint64_t)pts[i];
        uint8_t b;
        for (b = 0; b < width; b++)
            p[i * width + b] = (uint8_t)(v >> (8u * b));
    }
    put_u32le(p + payload, plb_crc32c(0, p, payload));

    *out_len = total;
    return PLB_OK;
}

/* ------------------------------------------------------------------ */
/* Decoder                                                            */
/* ------------------------------------------------------------------ */

/*
 * Fused payload decode + CRC32C: unpacks count*dim components into out
 * while accumulating the payload CRC in the same single memory sweep.
 * Returns the CRC32C of the payload bytes exactly as stored.
 *
 * The caller compares the returned CRC with the trailer; on mismatch it
 * zeroes the region so no bad segment ever survives in the result.
 */
static uint32_t decode_and_crc_sw(const uint8_t *p, int64_t *out,
                                  size_t ncomp, uint8_t width)
{
    uint32_t crc = 0xFFFFFFFFu;
    size_t i;
    uint8_t b;
    crc32c_init();
    for (i = 0; i < ncomp; i++) {
        uint64_t v = 0;
        for (b = 0; b < width; b++) {
            uint8_t byte = p[i * width + b];
            crc = crc32c_table[(crc ^ byte) & 0xFFu] ^ (crc >> 8);
            v |= (uint64_t)byte << (8u * b);
        }
        if (width < 8u) { /* sign-extend */
            uint64_t sign = 1ull << (width * 8u - 1u);
            if (v & sign)
                v |= ~((1ull << (width * 8u)) - 1u);
        }
        out[i] = (int64_t)v;
    }
    return ~crc;
}

#if PLB_HAVE_SSE42
__attribute__((target("sse4.2")))
static uint32_t decode_and_crc_hw(const uint8_t *p, int64_t *out,
                                  size_t ncomp, uint8_t width)
{
    uint32_t crc = 0xFFFFFFFFu;
    size_t i;
    switch (width) {
    case 1:
        for (i = 0; i < ncomp; i++) {
            uint8_t v = p[i];
            crc = _mm_crc32_u8(crc, v);
            out[i] = (int64_t)(int8_t)v;
        }
        break;
    case 2:
        for (i = 0; i < ncomp; i++) {
            uint16_t v = (uint16_t)((uint16_t)p[2 * i] |
                                    ((uint16_t)p[2 * i + 1] << 8));
            crc = _mm_crc32_u16(crc, v);
            out[i] = (int64_t)(int16_t)v;
        }
        break;
    case 4:
        for (i = 0; i < ncomp; i++) {
            uint32_t v;
            memcpy(&v, p + 4 * i, 4);
            crc = _mm_crc32_u32(crc, v);
            out[i] = (int64_t)(int32_t)v;
        }
        break;
    default: /* 8 */
        for (i = 0; i < ncomp; i++) {
            uint64_t v;
            memcpy(&v, p + 8 * i, 8);
            crc = _mm_crc32_u64(crc, v);
            out[i] = (int64_t)v;
        }
        break;
    }
    return ~crc;
}
#endif

static uint32_t plb_decode_and_crc(const uint8_t *p, int64_t *out,
                                   size_t ncomp, uint8_t width)
{
#if PLB_HAVE_SSE42
    if (plb_cpu_has_sse42())
        return decode_and_crc_hw(p, out, ncomp, width);
#endif
    return decode_and_crc_sw(p, out, ncomp, width);
}

plb_status plb_decode(const uint8_t *buf, size_t len,
                      int64_t *out, size_t out_cap, plb_header *hdr)
{
    uint8_t flags, dim, width;
    uint32_t count, hdr_crc, crc;
    uint64_t payload;
    size_t total;

    if (hdr != NULL)
        memset(hdr, 0, sizeof(*hdr));
    if (buf == NULL || out == NULL)
        return PLB_ERR_ARG;

    /* Sync check first: a wrong magic means we lost the block boundary. */
    if (len >= 4 && memcmp(buf, "PLB1", 4) != 0)
        return PLB_ERR_MISALIGNED;
    if (len < PLB_HEADER_SIZE)
        return PLB_ERR_TRUNCATED;

    /* Header integrity: proves count/width/flags were not torn. */
    hdr_crc = get_u32le(buf + 12);
    if (plb_crc32c(0, buf, 12) != hdr_crc)
        return PLB_ERR_MISALIGNED;

    if (buf[4] != PLB_VERSION)
        return PLB_ERR_INVALID;
    flags = buf[5];
    if ((flags & ~1u) != 0) /* reserved bits must be zero */
        return PLB_ERR_INVALID;
    dim = buf[6];
    width = buf[7];
    count = get_u32le(buf + 8);
    if (!plb_fields_valid(dim, width, count))
        return PLB_ERR_INVALID;

    /* Cross-check: declared count*dim*width must match the buffer. */
    payload = (uint64_t)count * dim * width;
    if (payload > (uint64_t)SIZE_MAX - PLB_HEADER_SIZE - PLB_TRAILER_SIZE)
        return PLB_ERR_INVALID;
    total = (size_t)payload + PLB_HEADER_SIZE + PLB_TRAILER_SIZE;
    if (len < total)
        return PLB_ERR_TRUNCATED;
    if (len > total)
        return PLB_ERR_MISALIGNED;

    if (out_cap < (size_t)count * dim)
        return PLB_ERR_ARG;

    /*
     * Fused decode + CRC in one pass. If the trailer CRC does not match,
     * the just-written region is zeroed so that no bad segment remains
     * in the result.
     */
    crc = plb_decode_and_crc(buf + PLB_HEADER_SIZE, out,
                             (size_t)count * dim, width);
    if (crc != get_u32le(buf + PLB_HEADER_SIZE + (size_t)payload)) {
        memset(out, 0, (size_t)count * dim * sizeof(*out));
        return PLB_ERR_CORRUPT;
    }

    if (hdr != NULL) {
        hdr->closed = (uint8_t)(flags & 1u);
        hdr->dim = dim;
        hdr->width = width;
        hdr->count = count;
    }
    return PLB_OK;
}
