#ifndef FPD_H
#define FPD_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define FPD_MAGIC "FPD1"
#define FPD_VERSION 1u
#define FPD_HEADER_SIZE 16u
#define FPD_RECORD_SIZE 16u
#define FPD_CRC_SIZE 4u
#define FPD_MAX_RECORDS 1048576u
#define FPD_MAX_SCALE 8u
#define FPD_MAX_DIGITS 18u

typedef enum fpd_status {
    FPD_OK = 0,
    FPD_ERR_INVALID = 1,
    FPD_ERR_TRUNCATED = 2,
    FPD_ERR_MISALIGNED = 3,
    FPD_ERR_CORRUPT = 4
} fpd_status;

/* One exact fixed-point decimal: value = negative ? -m : m, with
 * m = mantissa * 10^-scale. */
typedef struct fpd_value {
    uint64_t mantissa_lo;
    uint32_t mantissa_hi; /* mantissa is at most 10^18-1, so hi is small */
    uint8_t scale;        /* 0..8 */
    uint8_t negative;     /* 0 or 1 */
} fpd_value;

/* Reflected Castagnoli CRC32C, init/final xor 0xFFFFFFFF. */
uint32_t fpd_crc32c(const uint8_t *data, size_t len);

/* Parse canonical decimal text into a normalized value. */
fpd_status fpd_parse(const char *text, fpd_value *out);

/* Render a value as canonical decimal text. Writes at most cap bytes
 * including the NUL terminator. */
fpd_status fpd_format(const fpd_value *v, char *out, size_t cap);

/* Validate the joint sign/scale/mantissa boundary of one record. */
fpd_status fpd_validate_record(const fpd_value *v);

/* Encode one 16-byte record. buf must hold FPD_RECORD_SIZE bytes. */
fpd_status fpd_encode_record(const fpd_value *v, uint8_t *buf);

/* Decode one 16-byte record without writing anything on failure. */
fpd_status fpd_decode_record(const uint8_t *buf, fpd_value *out);

/* Size of an encoded stream for n records, with or without CRC. */
size_t fpd_encoded_size(uint32_t n, int with_crc);

/* Encode a full stream. Returns FPD_ERR_INVALID if any record fails the
 * joint boundary check; in that case nothing is written. */
fpd_status fpd_encode(const fpd_value *values, uint32_t n, int with_crc,
                      uint8_t *buf, size_t buf_size, size_t *out_len);

/* Decode a full stream into the caller-provided array (capacity n_cap).
 * The output is written only after the entire stream validates. */
fpd_status fpd_decode(const uint8_t *buf, size_t len,
                      fpd_value *out, size_t n_cap, uint32_t *out_n);

const char *fpd_strerror(fpd_status s);

#ifdef __cplusplus
}
#endif

#endif
