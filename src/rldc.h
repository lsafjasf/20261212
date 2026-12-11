#ifndef RLDC_H
#define RLDC_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define RLDC_MAGIC "RDC1"
#define RLDC_VERSION 1u

/* Maximum number of int64 elements one block may hold.  The decoder
 * never allocates itself; this bound keeps a decoded block at 512 MiB
 * worst case and the whole benchmark process well under 192 MiB for the
 * supported workload sizes. */
#define RLDC_MAX_COUNT 134217728u /* 2^27 elements */

/* Long runs are split into records of at most this many elements, so a
 * run-length continuation always stays inside its own varint budget. */
#define RLDC_RUN_MAX 1000000u

typedef enum {
    RLDC_OK = 0,
    RLDC_ERR_INVALID = 1,    /* header/field/illegal combination       */
    RLDC_ERR_TRUNCATED = 2,  /* buffer ends before a record completes  */
    RLDC_ERR_MISALIGNED = 3, /* magic/CRC wrong or trailing junk       */
    RLDC_ERR_CORRUPT = 4,    /* payload CRC mismatch                   */
    RLDC_ERR_NOSPACE = 5     /* destination buffer too small           */
} rldc_status;

/* Independent budgets.  Each structural event (long-run continuation,
 * signed step, bucket crossing) is charged to exactly one counter, so
 * one class of event can never consume or mask another. */
typedef struct {
    uint64_t run_records;        /* RUN records: long-run budget        */
    uint64_t run_splits;         /* times a run exceeded RLDC_RUN_MAX   */
    uint64_t step_records;       /* STEP records: negative-step budget  */
    uint64_t step_negative;      /* STEP records carrying delta < 0     */
    uint64_t step_splits;        /* times a step exceeded RLDC_RUN_MAX  */
    uint64_t delta_blocks;       /* DELTAS blocks: bucket budget        */
    uint64_t bucket_crossings;   /* width changes between DELTAS blocks */
    uint64_t delta_elements;     /* elements emitted via DELTAS         */
    uint64_t total_elements;     /* elements reconstructed              */
} rldc_stats;

/* Encode count elements of src (little-endian int64 values) into dst.
 * Returns RLDC_OK and stores the encoded length in *out_len on success.
 * *stats, when non-NULL, receives the independent-budget accounting. */
rldc_status rldc_encode(const int64_t *src, size_t count,
                        uint8_t *dst, size_t dst_cap, size_t *out_len,
                        rldc_stats *stats);

/* Worst-case encoded size for count elements, including header/CRCs. */
size_t rldc_encode_bound(size_t count);

/* Validate and decode one RDC1 block from src into dst.  dst must hold
 * at least RLDC_MAX_COUNT slots; the true element count is written to
 * *out_count.  No element is emitted until every structural check has
 * passed, so an illegal block never leaves a partial result. */
rldc_status rldc_decode(const uint8_t *src, size_t src_len,
                        int64_t *dst, size_t dst_cap, size_t *out_count,
                        rldc_stats *stats);

const char *rldc_strerror(rldc_status status);

#ifdef __cplusplus
}
#endif

#endif /* RLDC_H */
