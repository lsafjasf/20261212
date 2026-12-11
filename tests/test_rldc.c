#define _POSIX_C_SOURCE 199309L

#include "../src/rldc.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures;

#define CHECK(cond, msg)                                              \
    do {                                                              \
        if (!(cond)) {                                                \
            printf("  FAIL: %s (%s:%d)\n", msg, __FILE__, __LINE__); \
            failures++;                                               \
        }                                                             \
    } while (0)

static uint64_t rng_state = 0x9E3779B97F4A7C15ull;

static uint32_t test_crc32c(const uint8_t *p, size_t n)
{
    static uint32_t tab[256];
    static int ready = 0;
    if (!ready) {
        for (uint32_t i = 0; i < 256; i++) {
            uint32_t c = i;
            for (int k = 0; k < 8; k++)
                c = (c & 1u) ? (c >> 1) ^ 0x82F63B78u : c >> 1;
            tab[i] = c;
        }
        ready = 1;
    }
    uint32_t crc = 0xFFFFFFFFu;
    while (n--)
        crc = tab[(crc ^ *p++) & 0xFFu] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFu;
}

/* Seeded CRC32C matching the decoder's second credential. */
static uint32_t test_crc32c_seed(const uint8_t *p, size_t n, uint32_t seed)
{
    static uint32_t tab[256];
    static int ready = 0;
    if (!ready) {
        for (uint32_t i = 0; i < 256; i++) {
            uint32_t c = i;
            for (int k = 0; k < 8; k++)
                c = (c & 1u) ? (c >> 1) ^ 0x82F63B78u : c >> 1;
            tab[i] = c;
        }
        ready = 1;
    }
    uint32_t crc = ~seed;
    while (n--)
        crc = tab[(crc ^ *p++) & 0xFFu] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFu;
}

static uint64_t rng_next(void)
{
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 7;
    rng_state ^= rng_state << 17;
    return rng_state;
}

static int roundtrip(const int64_t *in, size_t n, const char *name,
                     rldc_stats *enc_stats)
{
    size_t cap = rldc_encode_bound(n);
    uint8_t *buf = malloc(cap);
    int64_t *out = malloc(n * sizeof(int64_t));
    size_t enc_len = 0, dec_count = 0;
    rldc_stats dst;
    rldc_status e = rldc_encode(in, n, buf, cap, &enc_len, enc_stats);
    rldc_status d = rldc_decode(buf, enc_len, out, n, &dec_count, &dst);
    int ok = e == RLDC_OK && d == RLDC_OK && dec_count == n &&
             memcmp(in, out, n * sizeof(int64_t)) == 0;
    CHECK(ok, name);
    if (enc_stats) {
        CHECK(dst.run_records == enc_stats->run_records, "run budget kept");
        CHECK(dst.step_records == enc_stats->step_records, "step budget kept");
        CHECK(dst.delta_blocks == enc_stats->delta_blocks,
              "bucket budget kept");
        CHECK(dst.bucket_crossings == enc_stats->bucket_crossings,
              "crossings kept");
    }
    free(buf);
    free(out);
    return ok;
}

static void test_workloads(void)
{
    rldc_stats st;

    /* 1. extra-long run: forces split records on the run-only budget */
    {
        size_t n = 2500000;
        int64_t *a = malloc(n * sizeof(int64_t));
        for (size_t i = 0; i < n; i++)
            a[i] = 7;
        roundtrip(a, n, "long run", &st);
        CHECK(st.run_records >= 3, "long run split across records");
        CHECK(st.run_splits >= 2, "split counter charged");
        CHECK(st.step_records == 0 && st.delta_blocks == 0,
              "run event does not touch other budgets");
        free(a);
    }

    /* 2. negative step: signed deltas stay in the step budget */
    {
        size_t n = 100000;
        int64_t *a = malloc(n * sizeof(int64_t));
        a[0] = 500000;
        for (size_t i = 1; i < n; i++)
            a[i] = a[i - 1] - 3;
        roundtrip(a, n, "negative step", &st);
        CHECK(st.step_negative >= 1, "negative delta classified");
        CHECK(st.step_records >= 1 && st.run_records == 0,
              "step stays out of run budget");
        free(a);
    }

    /* 2b. extra-long negative step forces step-only split records */
    {
        size_t n = 2500000;
        int64_t *a = malloc(n * sizeof(int64_t));
        a[0] = 1000000000ll;
        for (size_t i = 1; i < n; i++)
            a[i] = a[i - 1] - 11;
        roundtrip(a, n, "long negative step", &st);
        CHECK(st.step_splits >= 2, "step split charged to step budget");
        CHECK(st.run_splits == 0 && st.run_records == 0,
              "step split never touches run budget");
        CHECK(st.delta_blocks == 0, "step split never touches buckets");
        free(a);
    }

    /* 3. bucket crossing: widening deltas open new budget blocks */
    {
        size_t n = 90000;
        int64_t *a = malloc(n * sizeof(int64_t));
        a[0] = 0;
        for (size_t i = 1; i < n; i++) {
            /* varying deltas inside each width band, so no STEP forms */
            int64_t d = (i < 30000) ? 1 + (int64_t)(i % 60)
                      : (i < 60000) ? 40000 + (int64_t)(i % 1000)
                      : 3000000000ll + (int64_t)(i % 1000);
            a[i] = a[i - 1] + d;
        }
        roundtrip(a, n, "bucket crossing", &st);
        CHECK(st.bucket_crossings >= 2, "each crossing counted once");
        CHECK(st.run_records == 0 && st.step_records == 0,
              "crossings stay in bucket budget");
        free(a);
    }

    /* 4. mixed: all three budgets exercised together, none masked */
    {
        size_t n = 200000;
        int64_t *a = malloc(n * sizeof(int64_t));
        a[0] = 1;
        for (size_t i = 1; i < n; i++) {
            if (i % 17 == 0)
                a[i] = a[i - 1];                 /* run element */
            else if (i % 50 == 0) {
                a[i] = a[i - 1] - 100000;        /* negative step */
                for (size_t k = 1; k < 4 && i + k < n; k++)
                    a[i + k] = a[i + k - 1] - 100000;
                i += 3;
            }
            else
                a[i] = a[i - 1] + (int64_t)(rng_next() % 7) - 3;
        }
        roundtrip(a, n, "mixed", &st);
        CHECK(st.run_records >= 1, "mixed: run budget used");
        CHECK(st.step_negative >= 1, "mixed: negative-step budget used");
        CHECK(st.delta_blocks >= 1, "mixed: bucket budget used");
        free(a);
    }

    /* 5. edge values */
    {
        int64_t a[] = { INT64_MIN, INT64_MAX, 0, -1, 1, INT64_MIN + 1 };
        rldc_stats s;
        roundtrip(a, sizeof(a) / sizeof(a[0]), "edge values", &s);
    }
}

static void test_fuzz_roundtrip(void)
{
    for (int iter = 0; iter < 400; iter++) {
        size_t n = 1 + (rng_next() % 5000);
        int64_t *a = malloc(n * sizeof(int64_t));
        int mode = (int)(rng_next() % 4);
        a[0] = (int64_t)rng_next();
        for (size_t i = 1; i < n; i++) {
            switch (mode) {
            case 0:
                a[i] = a[i - 1] + (int64_t)(rng_next() % 11) - 5;
                break;
            case 1:
                a[i] = a[i - 1] - (int64_t)(rng_next() % 1000);
                break;
            case 2:
                a[i] = (rng_next() % 20 == 0) ? a[i - 1]
                                               : (int64_t)rng_next();
                break;
            default:
                a[i] = (int64_t)rng_next();
                break;
            }
        }
        if (!roundtrip(a, n, "fuzz roundtrip", NULL))
            break;
        free(a);
    }
}

/* Every buffer handed here must be rejected; a decoder that emits
 * elements on corrupt input fails the 100% rejection requirement. */
static void must_reject(const uint8_t *buf, size_t len, size_t cap,
                        const char *name)
{
    int64_t *out = malloc(cap * sizeof(int64_t));
    memset(out, 0x5A, cap * sizeof(int64_t));
    size_t got = 0;
    rldc_status s = rldc_decode(buf, len, out, cap, &got, NULL);
    CHECK(s != RLDC_OK, name);
    free(out);
}

static uint8_t *encode_sample(size_t n, size_t *out_len)
{
    int64_t *a = malloc(n * sizeof(int64_t));
    a[0] = 100;
    for (size_t i = 1; i < n; i++)
        a[i] = a[i - 1] + (int64_t)(i % 5) - 2;
    size_t cap = rldc_encode_bound(n);
    uint8_t *buf = malloc(cap);
    rldc_encode(a, n, buf, cap, out_len, NULL);
    free(a);
    return buf;
}

static void test_rejection(void)
{
    size_t len;
    uint8_t *good = encode_sample(4000, &len);

    /* structural damage */
    {
        uint8_t *b;
        b = malloc(len);
        memcpy(b, good, len);
        b[0] = 'X';
        must_reject(b, len, 4000, "bad magic");
        free(b);

        b = malloc(len);
        memcpy(b, good, len);
        b[4] = 99;
        must_reject(b, len, 4000, "bad version");
        free(b);

        must_reject(good, len - 1, 4000, "truncated tail");
        must_reject(good, 0, 4000, "empty buffer");

        b = malloc(len + 3);
        memcpy(b, good, len);
        memset(b + len, 0xAA, 3);
        must_reject(b, len + 3, 4000, "trailing junk");
        free(b);

        b = malloc(len);
        memcpy(b, good, len);
        b[len - 1] ^= 0x01;
        must_reject(b, len, 4000, "payload CRC corruption");
        free(b);

        b = malloc(len);
        memcpy(b, good, len);
        b[20] ^= 0x01;
        must_reject(b, len, 4000, "header CRC corruption");
        free(b);

        b = malloc(len);
        memcpy(b, good, len);
        b[8] = 0;
        must_reject(b, len, 4000, "zero element count");
        free(b);

        b = malloc(len);
        memcpy(b, good, len);
        b[8] = 0xFF;
        b[9] = 0xFF;
        b[10] = 0xFF;
        b[11] = 0x7F;
        must_reject(b, len, 4000, "count beyond limit");
        free(b);
    }

    /* hand-built illegal payloads with recomputed CRCs, so only the
     * semantic illegal combination can trigger the rejection. */
    {
        uint8_t block[128];

        /* build_block: count elements, anchor first, payload copied in */
        #define BUILD_BLOCK(cnt, payload, plen, out_len)                  \
            do {                                                          \
                uint32_t _pl = (plen);                                    \
                int64_t _anchor = 10;                                     \
                size_t _n = 0;                                            \
                memcpy(block, RLDC_MAGIC, 4); _n = 4;                     \
                block[_n++] = RLDC_VERSION;                               \
                block[_n++] = 0; block[_n++] = 0; block[_n++] = 0;        \
                block[_n++] = (uint8_t)(cnt);                             \
                block[_n++] = 0; block[_n++] = 0; block[_n++] = 0;        \
                block[_n++] = (uint8_t)_pl;                               \
                block[_n++] = (uint8_t)(_pl >> 8);                        \
                block[_n++] = (uint8_t)(_pl >> 16);                       \
                block[_n++] = (uint8_t)(_pl >> 24);                       \
                block[_n++] = 0; block[_n++] = 0;                         \
                block[_n++] = 0; block[_n++] = 0; /* crc_b placeholder */ \
                block[_n++] = 0; block[_n++] = 0;                         \
                block[_n++] = 0; block[_n++] = 0; /* hdr crc placeholder */ \
                memcpy(block + _n, &_anchor, 8); _n += 8;                 \
                memcpy(block + _n, (payload), (plen));                    \
                _n += (plen);                                             \
                uint32_t _crcb = test_crc32c_seed(block + 28, _pl,       \
                                                   0xDEADBEEFu);          \
                block[20] = (uint8_t)_crcb;                               \
                block[21] = (uint8_t)(_crcb >> 8);                        \
                block[22] = (uint8_t)(_crcb >> 16);                       \
                block[23] = (uint8_t)(_crcb >> 24);                       \
                uint32_t _hc = test_crc32c(block, 24);                    \
                block[24] = (uint8_t)_hc;                                 \
                block[25] = (uint8_t)(_hc >> 8);                          \
                block[26] = (uint8_t)(_hc >> 16);                         \
                block[27] = (uint8_t)(_hc >> 24);                         \
                uint32_t _pca = test_crc32c(block + 28, _pl);             \
                uint32_t _pcb = _crcb;                                    \
                block[_n++] = (uint8_t)_pca;                              \
                block[_n++] = (uint8_t)(_pca >> 8);                       \
                block[_n++] = (uint8_t)(_pca >> 16);                      \
                block[_n++] = (uint8_t)(_pca >> 24);                      \
                block[_n++] = (uint8_t)_pcb;                              \
                block[_n++] = (uint8_t)(_pcb >> 8);                       \
                block[_n++] = (uint8_t)(_pcb >> 16);                      \
                block[_n++] = (uint8_t)(_pcb >> 24);                      \
                *(out_len) = _n;                                          \
            } while (0)

        size_t blen;
        uint8_t pay[32];
        size_t pn;

        /* reserved tag */
        pn = 0;
        pay[pn++] = 0x77;
        pay[pn++] = 0x01;
        BUILD_BLOCK(2, pay, pn, &blen);
        must_reject(block, blen, 4, "reserved tag");

        /* STEP with non-canonical width: delta 5 must use width 1, not 4 */
        pn = 0;
        pay[pn++] = 0x24; /* TAG_STEP4 */
        memset(pay + pn, 0, 4);
        pay[pn] = 5;
        pn += 4;
        pay[pn++] = 0x01; /* count = 1 */
        BUILD_BLOCK(2, pay, pn, &blen);
        must_reject(block, blen, 4, "non-canonical step width");

        /* zero run count */
        pn = 0;
        pay[pn++] = 0x10; /* TAG_RUN */
        memset(pay + pn, 0, 8);
        pn += 8;
        pay[pn++] = 0x00; /* count = 0 */
        BUILD_BLOCK(1, pay, pn, &blen);
        must_reject(block, blen, 4, "zero run count");

        /* RUN count above the run-only budget */
        pn = 0;
        pay[pn++] = 0x10;
        memset(pay + pn, 0, 8);
        pn += 8;
        pay[pn++] = 0x80;
        pay[pn++] = 0x40; /* ULEB 0x2000 = 8192 ... craft > RUN_MAX */
        BUILD_BLOCK(1, pay, pn, &blen);
        must_reject(block, blen, (size_t)1 + 8192, "run count over budget");

        /* non-canonical varint (trailing zero group) */
        pn = 0;
        pay[pn++] = 0x10;
        memset(pay + pn, 0, 8);
        pn += 8;
        pay[pn++] = 0x81;
        pay[pn++] = 0x00; /* encodes 1 with a redundant group */
        BUILD_BLOCK(1, pay, pn, &blen);
        must_reject(block, blen, 4, "non-canonical varint");

        /* declared count larger than records provide */
        pn = 0;
        pay[pn++] = 0x10;
        memset(pay + pn, 0, 8);
        pn += 8;
        pay[pn++] = 0x02;
        BUILD_BLOCK(9, pay, pn, &blen);
        must_reject(block, blen, 16, "records short of declared count");

        #undef BUILD_BLOCK
    }

    /* random mutation fuzz: every mutated block must be rejected */
    {
        int rejected = 0, trials = 5000;
        for (int t = 0; t < trials; t++) {
            uint8_t *b = malloc(len);
            memcpy(b, good, len);
            int mutations = 1 + (int)(rng_next() % 3);
            for (int m = 0; m < mutations; m++) {
                size_t pos = rng_next() % len;
                uint8_t nv = (uint8_t)rng_next();
                if (nv == b[pos])
                    nv = (uint8_t)(nv ^ 0xA5); /* force a real change */
                b[pos] = nv;
            }
            int64_t *out = malloc(4000 * sizeof(int64_t));
            size_t got = 0;
            if (rldc_decode(b, len, out, 4000, &got, NULL) != RLDC_OK)
                rejected++;
            free(out);
            free(b);
        }
        CHECK(rejected == trials, "all mutated blocks rejected");
    }

    free(good);
}

int main(void)
{
    printf("== workload round-trips ==\n");
    test_workloads();
    printf("== randomized round-trips ==\n");
    test_fuzz_roundtrip();
    printf("== illegal combination rejection ==\n");
    test_rejection();
    if (failures) {
        printf("%d check(s) failed\n", failures);
        return 1;
    }
    printf("all tests passed\n");
    return 0;
}
