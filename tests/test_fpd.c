#include "../src/fpd.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures;
static int checks;

#define CHECK(cond)                                                     \
    do {                                                                \
        checks++;                                                       \
        if (!(cond)) {                                                  \
            failures++;                                                 \
            printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);     \
        }                                                               \
    } while (0)

static void check_parse_format(const char *input, const char *canonical)
{
    fpd_value v;
    char buf[64];
    CHECK(fpd_parse(input, &v) == FPD_OK);
    CHECK(fpd_format(&v, buf, sizeof buf) == FPD_OK);
    if (strcmp(buf, canonical) != 0) {
        failures++;
        printf("FAIL canonical: parse(%s) -> %s, want %s\n",
               input, buf, canonical);
    }
}

static void check_reject_text(const char *input)
{
    fpd_value v;
    fpd_status st = fpd_parse(input, &v);
    if (st != FPD_ERR_INVALID) {
        failures++;
        printf("FAIL reject: %s accepted (status %d)\n", input, (int)st);
    }
}

static void test_text(void)
{
    check_parse_format("0.00000001", "0.00000001");
    check_parse_format("1", "1");
    check_parse_format("+1", "1");
    check_parse_format("-1", "-1");
    check_parse_format("1.20", "1.2");
    check_parse_format("-1.2300", "-1.23");
    check_parse_format("001.23", "1.23");
    check_parse_format(".5", "0.5");
    check_parse_format("-.00000001", "-0.00000001");
    check_parse_format("999999999999999999", "999999999999999999");
    check_parse_format("9.00000001", "9.00000001");
    check_parse_format("99.99999999", "99.99999999");
    check_parse_format("123456789012345678", "123456789012345678");

    check_reject_text("");
    check_reject_text("-");
    check_reject_text(".");
    check_reject_text("abc");
    check_reject_text("1.2.3");
    check_reject_text(" 1");
    check_reject_text("1 ");
    check_reject_text("1e3");
    check_reject_text("1_000");
    check_reject_text("0");
    check_reject_text("-0");
    check_reject_text("0.0");
    check_reject_text("0.000000001");      /* scale 9 */
    check_reject_text("1.000000001");      /* 9 fractional digits */
    check_reject_text("1234567890123456789"); /* 19 digits */
    check_reject_text("1000000000000000000"); /* 10^18 */
    check_reject_text("9999999999999999990"); /* 19 significant digits */
    check_reject_text("0000000000000000000000000000001"); /* long zeros */
    check_reject_text("999999999999999999999999999999");  /* huge, no round */
    check_reject_text("1.00000000999999");                 /* >8 frac digits */
    check_reject_text("++1");
    check_reject_text("1..0");
}

static void test_no_pollution(void)
{
    /* A rejected over-long/over-precision value must leave any later,
     * legal field fully decodable: the parser has no hidden state. */
    const char *bad[] = {"1.000000001", "1234567890123456789",
                         "9999999999999999999999", "0"};
    const char *good = "42.5";
    size_t k;
    for (k = 0; k < sizeof bad / sizeof bad[0]; k++) {
        fpd_value rejected = {7, 7, 7, 1};
        fpd_value clean;
        CHECK(fpd_parse(bad[k], &rejected) == FPD_ERR_INVALID);
        /* The output object is untouched on failure. */
        CHECK(rejected.mantissa_lo == 7 && rejected.scale == 7);
        CHECK(fpd_parse(good, &clean) == FPD_OK);
        CHECK(clean.mantissa_lo == 425 && clean.scale == 1);
    }

    /* Buffer too small reports INVALID without overwriting the buffer. */
    {
        fpd_value v;
        char tiny[3] = {'Z', 'Z', 'Z'};
        CHECK(fpd_parse("123456789012345678", &v) == FPD_OK);
        CHECK(fpd_format(&v, tiny, sizeof tiny) == FPD_ERR_INVALID);
        CHECK(tiny[0] == 'Z' && tiny[2] == 'Z');
    }
}

static void test_crc(void)
{
    static const uint8_t known[] = "123456789";
    CHECK(fpd_crc32c(known, 9) == 0xE3069283u);
}

static void test_record_bytes(void)
{
    fpd_value v, back;
    uint8_t rec[FPD_RECORD_SIZE];

    CHECK(fpd_parse("-12.34", &v) == FPD_OK);
    CHECK(fpd_encode_record(&v, rec) == FPD_OK);
    CHECK(rec[0] == 1u);          /* negative */
    CHECK(rec[1] == 4u + 2u);     /* biased scale */
    CHECK(rec[2] == 0 && rec[3] == 0);
    CHECK(fpd_decode_record(rec, &back) == FPD_OK);
    CHECK(back.negative == 1 && back.scale == 2);
    CHECK(back.mantissa_lo == 1234 && back.mantissa_hi == 0);

    /* Reserved flag bits must be rejected. */
    rec[0] = 0x02;
    CHECK(fpd_decode_record(rec, &back) == FPD_ERR_INVALID);
    rec[0] = 1u;
    /* Reserved record bytes. */
    rec[2] = 0xFF;
    CHECK(fpd_decode_record(rec, &back) == FPD_ERR_INVALID);
    rec[2] = 0;
    /* Scale out of range. */
    rec[1] = 3u;
    CHECK(fpd_decode_record(rec, &back) == FPD_ERR_INVALID);
    rec[1] = 13u;
    CHECK(fpd_decode_record(rec, &back) == FPD_ERR_INVALID);
    rec[1] = 6u;
    /* Zero mantissa. */
    CHECK(fpd_decode_record(rec, &back) == FPD_OK);
    memset(rec + 4, 0, 12);
    CHECK(fpd_decode_record(rec, &back) == FPD_ERR_INVALID);
}

static void test_joint_boundary(void)
{
    fpd_value v;

    /* scale 8: at most 10 mantissa digits. 10^10 is exactly over. */
    v.negative = 0;
    v.scale = 8;
    v.mantissa_hi = 0;
    v.mantissa_lo = 9999999999ull;
    CHECK(fpd_validate_record(&v) == FPD_OK);
    v.mantissa_lo = 10000000000ull;
    CHECK(fpd_validate_record(&v) == FPD_ERR_INVALID);

    /* Same mantissa is legal at a coarser scale only if the joint
     * boundary still holds: 10^10 needs scale <= 8 with >= 11 positions,
     * i.e. it is illegal everywhere; 12345 is legal at scale 4. */
    v.mantissa_lo = 12345ull;
    v.scale = 4;
    CHECK(fpd_validate_record(&v) == FPD_OK);
    v.scale = 8;
    CHECK(fpd_validate_record(&v) == FPD_OK); /* 5 digits <= 10 */

    /* 18-digit mantissa legal only at scale 0. */
    v.scale = 0;
    v.mantissa_lo = 999999999999999999ull;
    CHECK(fpd_validate_record(&v) == FPD_OK);
    v.scale = 1;
    CHECK(fpd_validate_record(&v) == FPD_ERR_INVALID);

    v.scale = 0;
    v.mantissa_lo = 1000000000000000000ull; /* 10^18 */
    CHECK(fpd_validate_record(&v) == FPD_ERR_INVALID);
    v.mantissa_lo = 0;
    CHECK(fpd_validate_record(&v) == FPD_ERR_INVALID);
    v.scale = 9;
    v.mantissa_lo = 1;
    CHECK(fpd_validate_record(&v) == FPD_ERR_INVALID);

    /* Large (hi, lo) mantissa must be rejected, 96-bit field present. */
    v.negative = 0;
    v.scale = 0;
    v.mantissa_hi = 0x04000000u;
    v.mantissa_lo = 0x5765685600000000ull; /* combined value ~1.06e18 */
    CHECK(fpd_validate_record(&v) == FPD_ERR_INVALID);

    /* A sign value other than 0/1 cannot appear on the wire; verify the
     * structural reject through a raw record byte. */
    {
        uint8_t rec[FPD_RECORD_SIZE];
        fpd_value good = {1234ull, 0, 2, 1};
        fpd_value back;
        CHECK(fpd_encode_record(&good, rec) == FPD_OK);
        rec[0] = 2u;
        CHECK(fpd_decode_record(rec, &back) == FPD_ERR_INVALID);
    }
}

static void test_stream_roundtrip(int with_crc)
{
    const char *texts[] = {"1", "-2.5", "0.00000001", "999999999999999999",
                           "12.34567890", "12.3400", "7.77777777"};
    const uint32_t n = (uint32_t)(sizeof texts / sizeof texts[0]);
    fpd_value vals[7], back[7];
    uint8_t buf[256];
    size_t len = 0;
    uint32_t got = 0;
    uint32_t i;

    for (i = 0; i < n; i++)
        CHECK(fpd_parse(texts[i], &vals[i]) == FPD_OK);
    CHECK(fpd_encode(vals, n, with_crc, buf, sizeof buf, &len) == FPD_OK);
    CHECK(len == fpd_encoded_size(n, with_crc));
    CHECK(fpd_decode(buf, len, back, n, &got) == FPD_OK);
    CHECK(got == n);
    for (i = 0; i < n; i++) {
        CHECK(back[i].scale == vals[i].scale);
        CHECK(back[i].negative == vals[i].negative);
        CHECK(back[i].mantissa_lo == vals[i].mantissa_lo);
        CHECK(back[i].mantissa_hi == vals[i].mantissa_hi);
    }
}

static void test_stream_isolation(void)
{
    fpd_value vals[3];
    uint8_t buf[256];
    size_t len = 0;

    CHECK(fpd_parse("1.25", &vals[0]) == FPD_OK);
    CHECK(fpd_parse("2.5", &vals[1]) == FPD_OK);
    CHECK(fpd_parse("3.75", &vals[2]) == FPD_OK);
    CHECK(fpd_encode(vals, 3, 1, buf, sizeof buf, &len) == FPD_OK);

    /* Truncation, misalignment, bad count. */
    {
        fpd_value out[3] = {{0xDEAD, 0xBEEF, 7, 1}};
        uint32_t got = 99;
        CHECK(fpd_decode(buf, len - 1, out, 3, &got) == FPD_ERR_TRUNCATED);
        CHECK(got == 99); /* output untouched */
        CHECK(out[0].mantissa_lo == 0xDEAD);
        CHECK(fpd_decode(buf, len + 1, out, 3, &got) == FPD_ERR_MISALIGNED);
    }
    {
        fpd_value out[3];
        uint8_t bad[256];
        memcpy(bad, buf, len);
        bad[8] = 0; /* count -> 0 */
        /* recompute header CRC so the header itself is intact */
        bad[12] = 0; bad[13] = 0; bad[14] = 0; bad[15] = 0;
        {
            uint32_t c = fpd_crc32c(bad, 12);
            bad[12] = (uint8_t)c;
            bad[13] = (uint8_t)(c >> 8);
            bad[14] = (uint8_t)(c >> 16);
            bad[15] = (uint8_t)(c >> 24);
        }
        CHECK(fpd_decode(bad, len, out, 3, NULL) == FPD_ERR_MISALIGNED);
    }
    {
        fpd_value out[3];
        uint8_t bad[256];
        memcpy(bad, buf, len);
        bad[0] = 'X'; /* magic lost */
        CHECK(fpd_decode(bad, len, out, 3, NULL) == FPD_ERR_MISALIGNED);
    }

    /* Corrupt the last record: prefix must be zeroed, nothing shifted. */
    {
        fpd_value out[3];
        uint8_t bad[256];
        memcpy(bad, buf, len);
        bad[FPD_HEADER_SIZE + 2 * FPD_RECORD_SIZE + 1] = 13; /* bad scale */
        CHECK(fpd_decode(bad, len, out, 3, NULL) == FPD_ERR_INVALID);
        CHECK(out[0].mantissa_lo == 0);
        CHECK(out[1].mantissa_lo == 0);
        CHECK(out[2].mantissa_lo == 0);
    }

    /* Payload CRC corruption. */
    {
        fpd_value out[3];
        uint8_t bad[256];
        memcpy(bad, buf, len);
        bad[FPD_HEADER_SIZE + 8] ^= 0x01u; /* mantissa byte, still valid */
        CHECK(fpd_decode(bad, len, out, 3, NULL) == FPD_ERR_CORRUPT);
        CHECK(out[0].mantissa_lo == 0);
        CHECK(out[2].mantissa_lo == 0);
    }

    /* Capacity too small. */
    {
        fpd_value out[2];
        CHECK(fpd_decode(buf, len, out, 2, NULL) == FPD_ERR_INVALID);
    }

    /* Encoding an illegal record must refuse the whole stream. */
    {
        fpd_value illegal = {10000000000ull, 0, 8, 0};
        uint8_t badbuf[256];
        size_t badlen = 0;
        CHECK(fpd_validate_record(&illegal) == FPD_ERR_INVALID);
        CHECK(fpd_encode(&illegal, 1, 0, badbuf, sizeof badbuf,
                         &badlen) == FPD_ERR_INVALID);
    }
}

static uint64_t rng_state = 0x9E3779B97F4A7C15ull;

static uint64_t rng_next(void)
{
    uint64_t z = (rng_state += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

static void test_fuzz(size_t iters)
{
    size_t it;
    for (it = 0; it < iters; it++) {
        fpd_value src, dst;
        uint8_t rec[FPD_RECORD_SIZE];
        uint8_t scale = (uint8_t)(rng_next() % (FPD_MAX_SCALE + 1));
        uint64_t limit = 1ull;
        int digits;
        uint64_t m;

        /* Build a mantissa legal for the chosen scale. */
        for (digits = 0; digits < (int)FPD_MAX_DIGITS - (int)scale; digits++)
            limit *= 10ull;
        m = rng_next() % (limit - 1ull);
        if (m == 0)
            m = 1;
        while (scale > 0 && m % 10ull == 0ull)
            m = 1 + rng_next() % (limit - 2ull);
        src.mantissa_lo = m;
        src.mantissa_hi = 0;
        src.scale = scale;
        src.negative = (uint8_t)(rng_next() & 1u);

        CHECK(fpd_validate_record(&src) == FPD_OK);
        CHECK(fpd_encode_record(&src, rec) == FPD_OK);
        CHECK(fpd_decode_record(rec, &dst) == FPD_OK);
        CHECK(dst.mantissa_lo == src.mantissa_lo);
        CHECK(dst.mantissa_hi == src.mantissa_hi);
        CHECK(dst.scale == src.scale && dst.negative == src.negative);

        /* Text round-trip on the canonical form: parse normalizes
         * trailing fractional zeros, so canonicalize first. */
        {
            char a[64], b[64];
            fpd_value reparsed;
            fpd_value canon = src;
            while (canon.scale > 0 && canon.mantissa_lo % 10ull == 0ull) {
                canon.mantissa_lo /= 10ull;
                canon.scale--;
            }
            CHECK(fpd_format(&canon, a, sizeof a) == FPD_OK);
            CHECK(fpd_parse(a, &reparsed) == FPD_OK);
            CHECK(fpd_format(&reparsed, b, sizeof b) == FPD_OK);
            CHECK(strcmp(a, b) == 0);
            CHECK(reparsed.mantissa_lo == canon.mantissa_lo);
            CHECK(reparsed.scale == canon.scale);
            CHECK(reparsed.negative == canon.negative);
        }

        /* Random byte mutation must be rejected, never accepted wrong. */
        {
            uint8_t mutated[FPD_RECORD_SIZE];
            fpd_value maybe;
            uint8_t re_encoded[FPD_RECORD_SIZE];
            memcpy(mutated, rec, sizeof rec);
            mutated[rng_next() % FPD_RECORD_SIZE] ^=
                (uint8_t)(1u << (rng_next() % 8));
            if (fpd_decode_record(mutated, &maybe) == FPD_OK) {
                /* Every accepted value must itself satisfy the joint
                 * boundary and round-trip back to the same bytes. */
                CHECK(fpd_validate_record(&maybe) == FPD_OK);
                CHECK(fpd_encode_record(&maybe, re_encoded) == FPD_OK);
                CHECK(memcmp(re_encoded, mutated, sizeof rec) == 0);
            }
        }
    }
}

static void test_stream_fuzz(int with_crc)
{
    const uint32_t n = 257;
    fpd_value *src = calloc(n, sizeof *src);
    fpd_value *dst = calloc(n, sizeof *dst);
    uint8_t *buf = malloc(fpd_encoded_size(n, 1));
    size_t len = 0;
    uint32_t i, got = 0;

    CHECK(src && dst && buf);
    for (i = 0; i < n; i++) {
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
        src[i].scale = scale;
        src[i].negative = (uint8_t)(rng_next() & 1u);
    }
    CHECK(fpd_encode(src, n, with_crc, buf, fpd_encoded_size(n, 1),
                     &len) == FPD_OK);
    CHECK(fpd_decode(buf, len, dst, n, &got) == FPD_OK);
    CHECK(got == n);
    for (i = 0; i < n; i++) {
        CHECK(dst[i].mantissa_lo == src[i].mantissa_lo);
        CHECK(dst[i].scale == src[i].scale);
        CHECK(dst[i].negative == src[i].negative);
    }
    free(src);
    free(dst);
    free(buf);
}

int main(void)
{
    test_text();
    test_no_pollution();
    test_crc();
    test_record_bytes();
    test_joint_boundary();
    test_stream_roundtrip(0);
    test_stream_roundtrip(1);
    test_stream_isolation();
    test_fuzz(20000);
    test_stream_fuzz(0);
    test_stream_fuzz(1);

    if (failures) {
        printf("%d failures out of %d checks\n", failures, checks);
        return 1;
    }
    printf("all tests passed (%d checks)\n", checks);
    return 0;
}
