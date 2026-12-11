/*
 * plb.h - Binary polyline block (PLB1) decoder/encoder.
 *
 * A PLB1 block stores one polyline as a fixed header, a packed
 * little-endian coordinate payload and a CRC trailer:
 *
 *   offset  size  field
 *   0       4     magic "PLB1"
 *   4       1     version (must be 1)
 *   5       1     flags: bit0 = closed (1) / open (0), bits 1-7 reserved (0)
 *   6       1     dim: components per point, 2 or 3
 *   7       1     width: bytes per component, one of 1, 2, 4, 8
 *   8       4     count: number of points, 1..PLB_MAX_POINTS (u32 LE)
 *   12      4     header CRC32 (IEEE) over bytes 0..11
 *   16      N     payload: count*dim components, signed LE two's complement
 *   16+N    4     payload CRC32 (IEEE) over the N payload bytes
 *
 * The decoder jointly validates count, width and the open/closed flag
 * before emitting anything: the header CRC proves the header bytes are
 * intact, every field is range-checked, and count*dim*width must match
 * the payload length exactly. On any failure zero points are produced.
 */
#ifndef PLB_H
#define PLB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define PLB_VERSION 1u
#define PLB_HEADER_SIZE 16u
#define PLB_TRAILER_SIZE 4u
#define PLB_MAX_POINTS 1048576u /* keeps worst-case buffers far below 128 MB */

typedef enum {
    PLB_OK = 0,
    PLB_ERR_TRUNCATED,  /* buffer ends before the declared block end       */
    PLB_ERR_MISALIGNED, /* bad magic/header CRC, or trailing garbage       */
    PLB_ERR_INVALID,    /* field values violate the format (width/dim/...) */
    PLB_ERR_CORRUPT,    /* payload CRC mismatch                            */
    PLB_ERR_ARG         /* bad call arguments (NULL, capacity, ...)        */
} plb_status;

typedef struct {
    uint8_t  closed; /* 1 = closed ring, 0 = open polyline */
    uint8_t  dim;    /* components per point: 2 or 3       */
    uint8_t  width;  /* bytes per component: 1, 2, 4 or 8  */
    uint32_t count;  /* number of points                   */
} plb_header;

/* Encoded size of a block, or 0 if the parameters are invalid/overflow. */
size_t plb_encoded_size(uint8_t dim, uint8_t width, uint32_t count);

/*
 * Encode `count` points (count*dim int64 values in `pts`) into `buf`.
 * Components are truncated to `width` bytes (two's complement); callers
 * must ensure values fit. Returns PLB_OK and sets *out_len on success.
 */
plb_status plb_encode(uint8_t *buf, size_t cap, size_t *out_len,
                      const int64_t *pts, uint32_t count,
                      uint8_t dim, uint8_t width, uint8_t closed);

/*
 * Decode one PLB1 block from buf[0..len).
 *
 * On PLB_OK, `out` receives count*dim sign-extended component values and
 * *hdr (if non-NULL) the parsed header. `out` must hold at least
 * count*dim int64 values.
 *
 * On any error *hdr is zeroed and no bad segment enters the result:
 * errors detected before decoding (truncated, misaligned, invalid,
 * bad arguments) leave `out` completely untouched, while a payload
 * CRC mismatch (PLB_ERR_CORRUPT) is only known after the fused
 * decode pass, so the written region is zeroed again before returning.
 */
plb_status plb_decode(const uint8_t *buf, size_t len,
                      int64_t *out, size_t out_cap, plb_header *hdr);

const char *plb_status_str(plb_status st);

#ifdef __cplusplus
}
#endif

#endif /* PLB_H */
