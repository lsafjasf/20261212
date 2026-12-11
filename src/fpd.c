#include "fpd.h"

#include <string.h>

#if (defined(__x86_64__) || defined(__i386__)) && !defined(FPD_NO_HW_CRC)
#if defined(__GNUC__) || defined(__clang__)
#include <cpuid.h>
#define FPD_HAVE_CPUID 1
#endif
#endif

#ifdef FPD_HAVE_CPUID
#include <nmmintrin.h>
#endif

#ifdef FPD_HAVE_CPUID
__attribute__((target("sse4.2")))
static uint32_t crc32c_hw(const uint8_t *data, size_t len, uint32_t seed)
{
    size_t i = 0;
    uint64_t crc = seed;
    while (i + 8 <= len) {
        uint64_t word;
        memcpy(&word, data + i, 8);
        crc = _mm_crc32_u64(crc, word);
        i += 8;
    }
    if (i + 4 <= len) {
        uint32_t word;
        memcpy(&word, data + i, 4);
        crc = _mm_crc32_u32((uint32_t)crc, word);
        i += 4;
    }
    for (; i < len; i++)
        crc = _mm_crc32_u8((uint32_t)crc, data[i]);
    return (uint32_t)crc; /* raw register value; caller applies final xor */
}

static int crc32c_hw_available(void)
{
    unsigned int eax = 0, ebx = 0, ecx = 0, edx = 0;
    if (__get_cpuid(1, &eax, &ebx, &ecx, &edx))
        return (ecx & (1u << 20)) != 0; /* SSE4.2 */
    return 0;
}
#endif

static const uint64_t POW10[FPD_MAX_DIGITS + 1] = {
    1ull,
    10ull,
    100ull,
    1000ull,
    10000ull,
    100000ull,
    1000000ull,
    10000000ull,
    100000000ull,
    1000000000ull,
    10000000000ull,
    100000000000ull,
    1000000000000ull,
    10000000000000ull,
    100000000000000ull,
    1000000000000000ull,
    10000000000000000ull,
    100000000000000000ull,
    1000000000000000000ull
};

static uint32_t crc_table[8][256];
static int crc_table_ready;

static void crc_init(void)
{
    uint32_t i;
    int s, k;
    for (i = 0; i < 256u; i++) {
        uint32_t crc = i;
        for (k = 0; k < 8; k++)
            crc = (crc >> 1) ^ (0x82F63B78u & (uint32_t)(-(int32_t)(crc & 1u)));
        crc_table[0][i] = crc;
    }
    /* Standard reflected slicing-by-8 table recursion. */
    for (s = 1; s < 8; s++) {
        for (i = 0; i < 256u; i++) {
            uint32_t prev = crc_table[s - 1][i];
            crc_table[s][i] = (prev >> 8) ^ crc_table[0][prev & 0xFFu];
        }
    }
    crc_table_ready = 1;
}

uint32_t fpd_crc32c(const uint8_t *data, size_t len)
{
    uint32_t crc = 0xFFFFFFFFu;
    size_t i = 0;
    if (!crc_table_ready)
        crc_init();
#ifdef FPD_HAVE_CPUID
    if (crc32c_hw_available())
        return crc32c_hw(data, len, crc) ^ 0xFFFFFFFFu;
#endif
    for (i = 0; i + 8 <= len; i += 8) {
        crc ^= (uint32_t)data[i] | ((uint32_t)data[i + 1] << 8) |
               ((uint32_t)data[i + 2] << 16) |
               ((uint32_t)data[i + 3] << 24);
        crc = crc_table[7][crc & 0xFFu] ^
              crc_table[6][(crc >> 8) & 0xFFu] ^
              crc_table[5][(crc >> 16) & 0xFFu] ^
              crc_table[4][(crc >> 24) & 0xFFu] ^
              crc_table[3][data[i + 4]] ^
              crc_table[2][data[i + 5]] ^
              crc_table[1][data[i + 6]] ^
              crc_table[0][data[i + 7]];
    }
    for (; i < len; i++)
        crc = crc_table[0][(crc ^ data[i]) & 0xFFu] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFu;
}

static void put_le16(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
}

static void put_le32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static void put_le64(uint8_t *p, uint64_t v)
{
    int i;
    for (i = 0; i < 8; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}

static uint16_t get_le16(const uint8_t *p)
{
    return (uint16_t)(p[0] | ((uint16_t)p[1] << 8));
}

static uint32_t get_le32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static uint64_t get_le64(const uint8_t *p)
{
    uint64_t v = 0;
    int i;
    for (i = 0; i < 8; i++)
        v |= (uint64_t)p[i] << (8 * i);
    return v;
}

/* Decimal text grammar, no whitespace, no underscores, no exponent:
 *   [+|-] ( digits ['.' digits] | '.' digits )
 * The result is normalized to the finest scale: trailing fractional
 * zeros are removed while scale stays <= 8 and the mantissa fits. */
fpd_status fpd_parse(const char *text, fpd_value *out)
{
    const char *p = text;
    uint64_t mantissa = 0;
    int raw_digits = 0;
    int frac_digits = 0;
    int seen_dot = 0;
    int negative = 0;
    fpd_value v;

    if (!text || !out)
        return FPD_ERR_INVALID;

    if (*p == '+' || *p == '-') {
        negative = (*p == '-');
        p++;
    }

    for (; *p != '\0'; p++) {
        char c = *p;
        if (c == '.') {
            if (seen_dot)
                return FPD_ERR_INVALID;
            seen_dot = 1;
            continue;
        }
        if (c < '0' || c > '9')
            return FPD_ERR_INVALID;
        if (raw_digits >= (int)FPD_MAX_DIGITS + (int)FPD_MAX_SCALE)
            return FPD_ERR_INVALID; /* over-long input, no rounding */
        if (seen_dot) {
            if (frac_digits >= (int)FPD_MAX_SCALE)
                return FPD_ERR_INVALID; /* over-long fraction, no rounding */
            frac_digits++;
        }
        raw_digits++;
        if (mantissa > (UINT64_MAX - 9ull) / 10ull)
            return FPD_ERR_INVALID; /* would overflow, rejected not rounded */
        mantissa = mantissa * 10ull + (uint64_t)(unsigned)(c - '0');
    }

    if (raw_digits == 0 || mantissa == 0)
        return FPD_ERR_INVALID; /* zero and empty values are not records */
    if (mantissa >= POW10[FPD_MAX_DIGITS])
        return FPD_ERR_INVALID; /* precision overflow, no fallback */

    /* Canonicalize: drop trailing fractional zeros. */
    while (frac_digits > 0 && mantissa % 10ull == 0ull) {
        mantissa /= 10ull;
        frac_digits--;
    }

    if (mantissa >= POW10[FPD_MAX_DIGITS])
        return FPD_ERR_INVALID;

    v.mantissa_lo = mantissa;
    v.mantissa_hi = 0;
    v.scale = (uint8_t)frac_digits;
    v.negative = (uint8_t)negative;
    if (fpd_validate_record(&v) != FPD_OK)
        return FPD_ERR_INVALID;
    *out = v;
    return FPD_OK;
}

fpd_status fpd_format(const fpd_value *v, char *out, size_t cap)
{
    char digits[FPD_MAX_DIGITS + 1];
    size_t pos = 0;
    uint64_t m;
    int ndigits, i, int_digits;

    if (!v || !out || fpd_validate_record(v) != FPD_OK)
        return FPD_ERR_INVALID;

    m = v->mantissa_lo | ((uint64_t)v->mantissa_hi << 32);
    ndigits = 0;
    do {
        digits[ndigits++] = (char)('0' + (int)(m % 10ull));
        m /= 10ull;
    } while (m != 0);

    if (v->negative) {
        if (pos + 1 >= cap)
            return FPD_ERR_INVALID;
        out[pos++] = '-';
    }

    int_digits = ndigits - (int)v->scale;
    if (int_digits <= 0) {
        if (pos + 2 + (size_t)v->scale >= cap)
            return FPD_ERR_INVALID;
        out[pos++] = '0';
        out[pos++] = '.';
        for (i = 0; i < (int)v->scale - ndigits; i++)
            out[pos++] = '0';
        for (i = ndigits - 1; i >= 0; i--)
            out[pos++] = digits[i];
    } else {
        if (pos + (size_t)ndigits + (v->scale ? 1u : 0u) >= cap)
            return FPD_ERR_INVALID;
        for (i = ndigits - 1; i >= (int)v->scale; i--)
            out[pos++] = digits[i];
        if (v->scale)
            out[pos++] = '.';
        for (i = (int)v->scale - 1; i >= 0; i--)
            out[pos++] = digits[i];
    }
    out[pos] = '\0';
    return FPD_OK;
}

fpd_status fpd_validate_record(const fpd_value *v)
{
    uint64_t m;
    if (!v)
        return FPD_ERR_INVALID;
    if (v->scale > FPD_MAX_SCALE)
        return FPD_ERR_INVALID;
    if (v->negative > 1u)
        return FPD_ERR_INVALID;
    m = v->mantissa_lo | ((uint64_t)v->mantissa_hi << 32);
    if (m == 0 || m >= POW10[FPD_MAX_DIGITS])
        return FPD_ERR_INVALID;
    /* Joint sign/scale/mantissa boundary: no leading-zero padding at
     * this scale, so the digit count fits in 18-scale positions. */
    if (m >= POW10[FPD_MAX_DIGITS - v->scale])
        return FPD_ERR_INVALID;
    return FPD_OK;
}

fpd_status fpd_encode_record(const fpd_value *v, uint8_t *buf)
{
    if (!buf || fpd_validate_record(v) != FPD_OK)
        return FPD_ERR_INVALID;
    buf[0] = v->negative ? 1u : 0u;
    buf[1] = (uint8_t)(v->scale + 4u); /* biased */
    buf[2] = 0;
    buf[3] = 0;
    put_le32(buf + 4, v->mantissa_hi);
    put_le64(buf + 8, v->mantissa_lo);
    return FPD_OK;
}

fpd_status fpd_decode_record(const uint8_t *buf, fpd_value *out)
{
    fpd_value v;
    uint8_t rec_flags;
    uint8_t scale_raw;
    if (!buf || !out)
        return FPD_ERR_INVALID;

    rec_flags = buf[0];
    scale_raw = buf[1];
    if (rec_flags & 0xFEu)
        return FPD_ERR_INVALID; /* reserved record flag bits */
    if (get_le16(buf + 2) != 0u)
        return FPD_ERR_INVALID; /* reserved record bytes */
    if (scale_raw < 4u || scale_raw > 4u + FPD_MAX_SCALE)
        return FPD_ERR_INVALID;

    v.negative = (uint8_t)(rec_flags & 1u);
    v.scale = (uint8_t)(scale_raw - 4u);
    v.mantissa_hi = get_le32(buf + 4);
    v.mantissa_lo = get_le64(buf + 8);
    if (fpd_validate_record(&v) != FPD_OK)
        return FPD_ERR_INVALID;

    *out = v;
    return FPD_OK;
}

size_t fpd_encoded_size(uint32_t n, int with_crc)
{
    return (size_t)FPD_HEADER_SIZE +
           (size_t)n * FPD_RECORD_SIZE +
           (with_crc ? FPD_CRC_SIZE : 0u);
}

const char *fpd_strerror(fpd_status s)
{
    switch (s) {
    case FPD_OK:
        return "ok";
    case FPD_ERR_INVALID:
        return "invalid record or decimal text";
    case FPD_ERR_TRUNCATED:
        return "buffer truncated before declared records";
    case FPD_ERR_MISALIGNED:
        return "stream boundary lost: bad magic/version/flags or trailing bytes";
    case FPD_ERR_CORRUPT:
        return "CRC32C mismatch";
    default:
        return "unknown status";
    }
}

fpd_status fpd_encode(const fpd_value *values, uint32_t n, int with_crc,
                      uint8_t *buf, size_t buf_size, size_t *out_len)
{
    size_t total;
    uint32_t i;
    uint8_t flags;
    uint32_t crc;

    if (!values || !buf || n == 0u || n > FPD_MAX_RECORDS)
        return FPD_ERR_INVALID;
    total = fpd_encoded_size(n, with_crc);
    if (buf_size < total)
        return FPD_ERR_INVALID;

    /* Phase 1: every joint boundary must hold before a byte is emitted. */
    for (i = 0; i < n; i++) {
        if (fpd_validate_record(&values[i]) != FPD_OK)
            return FPD_ERR_INVALID;
    }

    flags = (uint8_t)(with_crc ? 1u : 0u);
    memcpy(buf, FPD_MAGIC, 4);
    buf[4] = FPD_VERSION;
    buf[5] = flags;
    put_le16(buf + 6, 0);
    put_le32(buf + 8, n);
    crc = fpd_crc32c(buf, 12);
    put_le32(buf + 12, crc);

    for (i = 0; i < n; i++) {
        if (fpd_encode_record(&values[i],
                              buf + FPD_HEADER_SIZE +
                                  (size_t)i * FPD_RECORD_SIZE) != FPD_OK) {
            memset(buf, 0, total);
            return FPD_ERR_INVALID;
        }
    }

    if (with_crc) {
        uint32_t payload_crc = fpd_crc32c(
            buf + FPD_HEADER_SIZE, (size_t)n * FPD_RECORD_SIZE);
        put_le32(buf + FPD_HEADER_SIZE + (size_t)n * FPD_RECORD_SIZE,
                 payload_crc);
    }
    if (out_len)
        *out_len = total;
    return FPD_OK;
}

#ifdef FPD_HAVE_CPUID
/* Fused payload pass with inlined hardware CRC. Returns FPD_OK and the
 * raw checksum register in *crc_out, or an error after zeroing the
 * written prefix so no bad/shifted field survives. */
__attribute__((target("sse4.2")))
static fpd_status decode_payload_hw(const uint8_t *payload, uint32_t count,
                                    fpd_value *out, int with_crc,
                                    uint32_t *crc_out)
{
    uint32_t i;
    uint64_t crc = 0xFFFFFFFFull;
    for (i = 0; i < count; i++) {
        const uint8_t *rp = payload + (size_t)i * FPD_RECORD_SIZE;
        uint32_t head;
        uint64_t word, m;

        if (with_crc) {
            memcpy(&word, rp, 8);
            crc = _mm_crc32_u64(crc, word);
            memcpy(&word, rp + 8, 8);
            crc = _mm_crc32_u64(crc, word);
        }

        memcpy(&head, rp, 4);
        if ((head & 0xFFFF0000u) != 0u ||
            (head & 0x0000FFFFu) < 0x00000400u ||
            (head & 0x0000FFFFu) > 0x00000C01u) {
            memset(out, 0, (size_t)i * sizeof(*out));
            return FPD_ERR_INVALID;
        }
        out[i].negative = (uint8_t)(head & 1u);
        out[i].scale = (uint8_t)(((head >> 8) & 0xFFu) - 4u);
        memcpy(&m, rp + 8, 8);
        out[i].mantissa_hi = 0;
        out[i].mantissa_lo = m;
        if (m == 0 || m >= POW10[FPD_MAX_DIGITS - out[i].scale]) {
            memset(out, 0, (size_t)i * sizeof(*out));
            return FPD_ERR_INVALID;
        }
    }
    *crc_out = (uint32_t)crc;
    return FPD_OK;
}
#endif

/* Portable fused pass using the slicing-by-8 software tables. */
static fpd_status decode_payload_sw(const uint8_t *payload, uint32_t count,
                                    fpd_value *out, int with_crc,
                                    uint32_t *crc_out)
{
    uint32_t i;
    uint32_t crc = 0xFFFFFFFFu;
    if (!crc_table_ready)
        crc_init();
    for (i = 0; i < count; i++) {
        const uint8_t *rp = payload + (size_t)i * FPD_RECORD_SIZE;
        uint32_t head, word;
        uint64_t m;

        if (with_crc) {
            word = (uint32_t)rp[0] | ((uint32_t)rp[1] << 8) |
                   ((uint32_t)rp[2] << 16) | ((uint32_t)rp[3] << 24);
            crc ^= word;
            crc = crc_table[7][crc & 0xFFu] ^
                  crc_table[6][(crc >> 8) & 0xFFu] ^
                  crc_table[5][(crc >> 16) & 0xFFu] ^
                  crc_table[4][(crc >> 24) & 0xFFu] ^
                  crc_table[3][rp[4]] ^ crc_table[2][rp[5]] ^
                  crc_table[1][rp[6]] ^ crc_table[0][rp[7]];
            word = (uint32_t)rp[8] | ((uint32_t)rp[9] << 8) |
                   ((uint32_t)rp[10] << 16) | ((uint32_t)rp[11] << 24);
            crc ^= word;
            crc = crc_table[7][crc & 0xFFu] ^
                  crc_table[6][(crc >> 8) & 0xFFu] ^
                  crc_table[5][(crc >> 16) & 0xFFu] ^
                  crc_table[4][(crc >> 24) & 0xFFu] ^
                  crc_table[3][rp[12]] ^ crc_table[2][rp[13]] ^
                  crc_table[1][rp[14]] ^ crc_table[0][rp[15]];
        }

        memcpy(&head, rp, 4);
        if ((head & 0xFFFF0000u) != 0u ||
            (head & 0x0000FFFFu) < 0x00000400u ||
            (head & 0x0000FFFFu) > 0x00000C01u) {
            memset(out, 0, (size_t)i * sizeof(*out));
            return FPD_ERR_INVALID;
        }
        out[i].negative = (uint8_t)(head & 1u);
        out[i].scale = (uint8_t)(((head >> 8) & 0xFFu) - 4u);
        memcpy(&m, rp + 8, 8);
        out[i].mantissa_hi = 0;
        out[i].mantissa_lo = m;
        if (m == 0 || m >= POW10[FPD_MAX_DIGITS - out[i].scale]) {
            memset(out, 0, (size_t)i * sizeof(*out));
            return FPD_ERR_INVALID;
        }
    }
    *crc_out = crc;
    return FPD_OK;
}

fpd_status fpd_decode(const uint8_t *buf, size_t len,
                      fpd_value *out, size_t n_cap, uint32_t *out_n)
{
    uint8_t flags;
    uint32_t count;
    int with_crc;
    size_t payload_len, expected;
    uint32_t running_crc = 0xFFFFFFFFu;

    if (!buf || !out)
        return FPD_ERR_INVALID;
    if (len < FPD_HEADER_SIZE)
        return FPD_ERR_TRUNCATED;
    if (memcmp(buf, FPD_MAGIC, 4) != 0)
        return FPD_ERR_MISALIGNED;
    if (get_le32(buf + 12) != fpd_crc32c(buf, 12))
        return FPD_ERR_MISALIGNED;
    if (buf[4] != FPD_VERSION)
        return FPD_ERR_MISALIGNED;
    flags = buf[5];
    if (flags & 0xFEu || get_le16(buf + 6) != 0u)
        return FPD_ERR_MISALIGNED;
    with_crc = (flags & 1u) != 0;
    count = get_le32(buf + 8);
    if (count == 0u || count > FPD_MAX_RECORDS)
        return FPD_ERR_MISALIGNED;
    if (n_cap < (size_t)count)
        return FPD_ERR_INVALID;

    payload_len = (size_t)count * FPD_RECORD_SIZE;
    expected = FPD_HEADER_SIZE + payload_len +
               (with_crc ? FPD_CRC_SIZE : 0u);
    if (len < expected)
        return FPD_ERR_TRUNCATED;
    if (len > expected)
        return FPD_ERR_MISALIGNED;

    /* Fused single-pass decode: checksum and joint boundary validation
     * share one memory traversal. On failure the helper zeroes every
     * record already written, so an over-long fraction or precision
     * fallback can never corrupt or shift a later field. */
    {
        fpd_status st;
        const uint8_t *payload = buf + FPD_HEADER_SIZE;
#ifdef FPD_HAVE_CPUID
        if (with_crc && crc32c_hw_available())
            st = decode_payload_hw(payload, count, out, with_crc, &running_crc);
        else
#endif
            st = decode_payload_sw(payload, count, out, with_crc, &running_crc);
        if (st != FPD_OK)
            return st;
    }

    if (with_crc) {
        running_crc ^= 0xFFFFFFFFu;
        if (running_crc !=
            get_le32(buf + FPD_HEADER_SIZE + payload_len)) {
            memset(out, 0, (size_t)count * sizeof(*out));
            return FPD_ERR_CORRUPT;
        }
    }
    if (out_n)
        *out_n = count;
    return FPD_OK;
}
