#ifndef PRC_H
#define PRC_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(__GNUC__) || defined(__clang__)
#define PRC_ALWAYS_INLINE __attribute__((always_inline)) inline
#else
#define PRC_ALWAYS_INLINE inline
#endif

#define PRC_STREAM_HEADER_BYTES 8u
#define PRC_FRAME_HEADER_BYTES 8u
#define PRC_WINDOW_BYTES (1536u * 1024u)
#define PRC_MAX_RECORD_BYTES 65535u
#define PRC_MAX_CONNECTION_BYTES (2u * 1024u * 1024u)

typedef enum {
    PRC_OK = 0,
    PRC_ERR_ARGUMENT = -1,
    PRC_ERR_NO_MEMORY = -2,
    PRC_ERR_MAGIC = -3,
    PRC_ERR_VERSION = -4,
    PRC_ERR_FLAGS = -5,
    PRC_ERR_RECORD_LENGTH = -6,
    PRC_ERR_MATCH = -7,
    PRC_ERR_BACKREF = -8,
    PRC_ERR_CALLBACK = -9,
    PRC_ERR_TRUNCATED = -10
} prc_status;

/*
 * The callback receives one complete reconstructed record. It is never called
 * for a partial frame, even when every byte arrives in a separate feed call.
 * Returning non-zero aborts the current feed with PRC_ERR_CALLBACK.
 */
typedef int (*prc_record_fn)(void *opaque, uint64_t sequence,
                             const uint8_t *record, size_t length);

enum prc_phase {
    PRC_PHASE_STREAM_HEADER = 0,
    PRC_PHASE_FRAME_HEADER = 1,
    PRC_PHASE_BODY = 2
};

struct prc_decoder {
    uint8_t header[PRC_FRAME_HEADER_BYTES];
    size_t header_used;
    size_t literal_needed;
    size_t literal_read;
    size_t history_len;
    size_t history_pos;
    uint64_t decoded_bytes;
    uint64_t records;
    uint16_t record_len;
    uint16_t match_len;
    uint32_t back;
    uint8_t phase;
    int error;
    uint8_t storage[];
};

typedef struct prc_decoder prc_decoder;
typedef struct prc_encoder prc_encoder;

/* Returns the canonical 8-byte PRC1 stream header. */
size_t prc_stream_header(uint8_t out[PRC_STREAM_HEADER_BYTES]);

/* Decoder lifetime and accounting. */
prc_decoder *prc_decoder_create(void);
void prc_decoder_destroy(prc_decoder *decoder);
void prc_decoder_reset(prc_decoder *decoder);
size_t prc_decoder_state_bytes(void);
size_t prc_decoder_allocated_bytes(void);

/*
 * Consume an arbitrary byte range. Records can span any number of calls, and
 * back-references can cross those call boundaries because the decode window is
 * part of the decoder, not an input buffer.
 *
 * On success, *consumed (when non-NULL) equals length. A negative status means
 * parsing stopped; *consumed identifies the prefix that was accepted.
 */
prc_status prc_decoder_feed(prc_decoder *decoder, const uint8_t *data,
                            size_t length, size_t *consumed,
                            prc_record_fn on_record, void *opaque);

/* Internal completion hook used by the inline one-byte fast path. */
prc_status prc_decoder_complete_body(prc_decoder *decoder,
                                     prc_record_fn on_record, void *opaque);
prc_status prc_decoder_complete_header(prc_decoder *decoder,
                                       prc_record_fn on_record, void *opaque);

/*
 * One-byte ingress. Header and literal transitions run inline; completion
 * hooks run the shared validation, window and callback logic.
 */
static PRC_ALWAYS_INLINE prc_status
prc_decoder_feed_byte(prc_decoder *decoder, uint8_t byte,
                      prc_record_fn on_record, void *opaque)
{
    if (decoder == NULL) {
        return PRC_ERR_ARGUMENT;
    }
    if (decoder->error != PRC_OK) {
        return (prc_status)decoder->error;
    }
    if (decoder->phase == PRC_PHASE_BODY) {
        if (decoder->literal_read < decoder->literal_needed) {
            uint8_t *record = decoder->storage + PRC_WINDOW_BYTES;
            record[decoder->match_len + decoder->literal_read] = byte;
            decoder->literal_read++;
            if (decoder->literal_read < decoder->literal_needed) {
                return PRC_OK;
            }
        }
        return prc_decoder_complete_body(decoder, on_record, opaque);
    }
    if (decoder->phase == PRC_PHASE_STREAM_HEADER ||
        decoder->phase == PRC_PHASE_FRAME_HEADER) {
        decoder->header[decoder->header_used++] = byte;
        if (decoder->header_used == PRC_FRAME_HEADER_BYTES) {
            return prc_decoder_complete_header(decoder, on_record, opaque);
        }
        return PRC_OK;
    }
    return PRC_ERR_ARGUMENT;
}

/*
 * Verify that the stream ends exactly after a complete frame. This is separate
 * from feed() because a short feed is valid until the sender declares EOF.
 */
prc_status prc_decoder_finish(const prc_decoder *decoder);

uint64_t prc_decoder_records(const prc_decoder *decoder);
size_t prc_decoder_history(const prc_decoder *decoder);

/*
 * Encoder. Write the stream header once, then encode records in order. The
 * destination bound for one frame is PRC_FRAME_HEADER_BYTES + record_length.
 */
prc_encoder *prc_encoder_create(void);
void prc_encoder_destroy(prc_encoder *encoder);
void prc_encoder_reset(prc_encoder *encoder);
size_t prc_encoder_state_bytes(void);
size_t prc_encoder_allocated_bytes(void);
size_t prc_encode_bound(size_t record_length);

prc_status prc_encoder_write(prc_encoder *encoder, const uint8_t *record,
                             size_t length, uint8_t *out, size_t out_capacity,
                             size_t *written);

#ifdef __cplusplus
}
#endif

#endif
