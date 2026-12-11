#include "prc.h"

#include <stdlib.h>
#include <string.h>

#define PRC_STREAM_VERSION 1u
#define PRC_HASH_BUCKETS 32768u

struct prc_encoder {
    uint64_t hash_pos[PRC_HASH_BUCKETS];
    uint64_t total;
    size_t history_len;
    size_t history_pos;
    uint8_t storage[];
};

static uint16_t read_u16le(const uint8_t *p)
{
    return (uint16_t)((uint16_t)p[0] | ((uint16_t)p[1] << 8));
}

static uint32_t read_u32le(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static void write_u16le(uint8_t *p, uint16_t value)
{
    p[0] = (uint8_t)value;
    p[1] = (uint8_t)(value >> 8);
}

static void write_u32le(uint8_t *p, uint32_t value)
{
    p[0] = (uint8_t)value;
    p[1] = (uint8_t)(value >> 8);
    p[2] = (uint8_t)(value >> 16);
    p[3] = (uint8_t)(value >> 24);
}

static uint8_t *decoder_window(prc_decoder *decoder)
{
    return decoder->storage;
}

static uint8_t *decoder_record(prc_decoder *decoder)
{
    return decoder->storage + PRC_WINDOW_BYTES;
}

static const uint8_t *const_decoder_window(const prc_decoder *decoder)
{
    return decoder->storage;
}

static size_t decoder_state_payload(void)
{
    return (size_t)PRC_WINDOW_BYTES + (size_t)PRC_MAX_RECORD_BYTES;
}

static size_t encoder_state_payload(void)
{
    return sizeof(struct prc_encoder) + (size_t)PRC_WINDOW_BYTES;
}

size_t prc_stream_header(uint8_t out[PRC_STREAM_HEADER_BYTES])
{
    if (out == NULL) {
        return 0;
    }
    out[0] = 'P';
    out[1] = 'R';
    out[2] = 'C';
    out[3] = '1';
    out[4] = PRC_STREAM_VERSION;
    out[5] = 0;
    out[6] = 0;
    out[7] = 0;
    return PRC_STREAM_HEADER_BYTES;
}

prc_decoder *prc_decoder_create(void)
{
    const size_t payload = decoder_state_payload();
    prc_decoder *decoder;

    if (payload > SIZE_MAX - sizeof(*decoder)) {
        return NULL;
    }
    decoder = (prc_decoder *)malloc(sizeof(*decoder) + payload);
    if (decoder == NULL) {
        return NULL;
    }
    decoder->header_used = 0;
    decoder->literal_needed = 0;
    decoder->literal_read = 0;
    decoder->history_len = 0;
    decoder->history_pos = 0;
    decoder->decoded_bytes = 0;
    decoder->records = 0;
    decoder->record_len = 0;
    decoder->match_len = 0;
    decoder->back = 0;
    decoder->phase = PRC_PHASE_STREAM_HEADER;
    decoder->error = PRC_OK;
    return decoder;
}

void prc_decoder_destroy(prc_decoder *decoder)
{
    free(decoder);
}

void prc_decoder_reset(prc_decoder *decoder)
{
    if (decoder == NULL) {
        return;
    }
    decoder->header_used = 0;
    decoder->literal_needed = 0;
    decoder->literal_read = 0;
    decoder->history_len = 0;
    decoder->history_pos = 0;
    decoder->decoded_bytes = 0;
    decoder->records = 0;
    decoder->record_len = 0;
    decoder->match_len = 0;
    decoder->back = 0;
    decoder->phase = PRC_PHASE_STREAM_HEADER;
    decoder->error = PRC_OK;
}

size_t prc_decoder_state_bytes(void)
{
    return decoder_state_payload();
}

size_t prc_decoder_allocated_bytes(void)
{
    return sizeof(struct prc_decoder) + decoder_state_payload();
}

uint64_t prc_decoder_records(const prc_decoder *decoder)
{
    return decoder == NULL ? 0 : decoder->records;
}

size_t prc_decoder_history(const prc_decoder *decoder)
{
    return decoder == NULL ? 0 : decoder->history_len;
}

static prc_status decoder_fail(prc_decoder *decoder, prc_status status)
{
    decoder->error = status;
    return status;
}

static void append_history(prc_decoder *decoder, const uint8_t *record,
                           size_t length)
{
    uint8_t *window = decoder_window(decoder);
    size_t first = PRC_WINDOW_BYTES - decoder->history_pos;

    if (first > length) {
        first = length;
    }
    memcpy(window + decoder->history_pos, record, first);
    if (length > first) {
        memcpy(window, record + first, length - first);
    }

    decoder->history_pos += length;
    if (decoder->history_pos >= PRC_WINDOW_BYTES) {
        decoder->history_pos -= PRC_WINDOW_BYTES;
    }
    decoder->history_len += length;
    if (decoder->history_len > PRC_WINDOW_BYTES) {
        decoder->history_len = PRC_WINDOW_BYTES;
    }
    decoder->decoded_bytes += length;
}

static prc_status finish_record(prc_decoder *decoder, prc_record_fn on_record,
                                void *opaque)
{
    const uint8_t *record = decoder_record(decoder);
    const uint64_t sequence = decoder->records;
    prc_status status = PRC_OK;

    append_history(decoder, record, decoder->record_len);
    decoder->records++;
    decoder->phase = PRC_PHASE_FRAME_HEADER;
    decoder->header_used = 0;
    decoder->literal_needed = 0;
    decoder->literal_read = 0;

    if (on_record != NULL &&
        on_record(opaque, sequence, record, decoder->record_len) != 0) {
        status = PRC_ERR_CALLBACK;
    }
    return status;
}

prc_status prc_decoder_complete_body(prc_decoder *decoder,
                                     prc_record_fn on_record, void *opaque)
{
    prc_status status;

    if (decoder == NULL) {
        return PRC_ERR_ARGUMENT;
    }
    if (decoder->phase != PRC_PHASE_BODY ||
        decoder->literal_read != decoder->literal_needed) {
        decoder->error = PRC_ERR_ARGUMENT;
        return PRC_ERR_ARGUMENT;
    }
    status = finish_record(decoder, on_record, opaque);
    if (status != PRC_OK) {
        decoder->error = status;
    }
    return status;
}

static prc_status accept_frame_header(prc_decoder *decoder)
{
    const uint8_t *header = decoder->header;
    size_t source;
    size_t remaining;

    decoder->record_len = read_u16le(header);
    decoder->match_len = read_u16le(header + 2);
    decoder->back = read_u32le(header + 4);

    if (decoder->record_len == 0) {
        return decoder_fail(decoder, PRC_ERR_RECORD_LENGTH);
    }
    if (decoder->match_len > decoder->record_len) {
        return decoder_fail(decoder, PRC_ERR_MATCH);
    }
    if (decoder->match_len == 0) {
        if (decoder->back != 0) {
            return decoder_fail(decoder, PRC_ERR_BACKREF);
        }
    } else if (decoder->back == 0 || decoder->back < decoder->match_len ||
               decoder->back > decoder->history_len) {
        return decoder_fail(decoder, PRC_ERR_BACKREF);
    }

    if (decoder->match_len != 0) {
        uint8_t *record = decoder_record(decoder);
        const uint8_t *window = const_decoder_window(decoder);
        size_t back = decoder->back;
        size_t copied = 0;

        source = decoder->history_pos;
        source = source >= back ? source - back
                                : PRC_WINDOW_BYTES - (back - source);
        remaining = decoder->match_len;
        while (copied < remaining) {
            size_t chunk = PRC_WINDOW_BYTES - source;
            if (chunk > remaining - copied) {
                chunk = remaining - copied;
            }
            memcpy(record + copied, window + source, chunk);
            copied += chunk;
            source += chunk;
            if (source == PRC_WINDOW_BYTES) {
                source = 0;
            }
        }
    }

    decoder->literal_needed = decoder->record_len - decoder->match_len;
    decoder->literal_read = 0;
    decoder->header_used = 0;
    decoder->phase = PRC_PHASE_BODY;
    return PRC_OK;
}

prc_status prc_decoder_complete_header(prc_decoder *decoder,
                                       prc_record_fn on_record, void *opaque)
{
    prc_status status;

    if (decoder == NULL) {
        return PRC_ERR_ARGUMENT;
    }
    if (decoder->header_used != PRC_FRAME_HEADER_BYTES ||
        (decoder->phase != PRC_PHASE_STREAM_HEADER &&
         decoder->phase != PRC_PHASE_FRAME_HEADER)) {
        decoder->error = PRC_ERR_ARGUMENT;
        return PRC_ERR_ARGUMENT;
    }

    if (decoder->phase == PRC_PHASE_STREAM_HEADER) {
        if (decoder->header[0] != 'P' || decoder->header[1] != 'R' ||
            decoder->header[2] != 'C' || decoder->header[3] != '1') {
            return decoder_fail(decoder, PRC_ERR_MAGIC);
        }
        if (decoder->header[4] != PRC_STREAM_VERSION) {
            return decoder_fail(decoder, PRC_ERR_VERSION);
        }
        if (decoder->header[5] != 0 || decoder->header[6] != 0 ||
            decoder->header[7] != 0) {
            return decoder_fail(decoder, PRC_ERR_FLAGS);
        }
        decoder->header_used = 0;
        decoder->phase = PRC_PHASE_FRAME_HEADER;
        return PRC_OK;
    }

    status = accept_frame_header(decoder);
    if (status != PRC_OK || decoder->literal_needed != 0) {
        return status;
    }
    status = finish_record(decoder, on_record, opaque);
    if (status != PRC_OK) {
        decoder->error = status;
    }
    return status;
}

prc_status prc_decoder_feed(prc_decoder *decoder, const uint8_t *data,
                            size_t length, size_t *consumed,
                            prc_record_fn on_record, void *opaque)
{
    size_t offset = 0;
    prc_status status = PRC_OK;

    if (decoder == NULL || (data == NULL && length != 0)) {
        if (consumed != NULL) {
            *consumed = 0;
        }
        return PRC_ERR_ARGUMENT;
    }
    if (decoder->error != PRC_OK) {
        if (consumed != NULL) {
            *consumed = 0;
        }
        return (prc_status)decoder->error;
    }

    while (offset < length) {
        status = prc_decoder_feed_byte(decoder, data[offset], on_record, opaque);
        offset++;
        if (status != PRC_OK) {
            break;
        }
    }

    if (consumed != NULL) {
        *consumed = offset;
    }
    if (status != PRC_OK) {
        if (decoder->error == PRC_OK) {
            decoder->error = status;
        }
        return (prc_status)decoder->error;
    }
    return PRC_OK;
}

prc_status prc_decoder_finish(const prc_decoder *decoder)
{
    if (decoder == NULL) {
        return PRC_ERR_ARGUMENT;
    }
    if (decoder->error != PRC_OK) {
        return (prc_status)decoder->error;
    }
    if (decoder->phase != PRC_PHASE_FRAME_HEADER ||
        decoder->header_used != 0) {
        return PRC_ERR_TRUNCATED;
    }
    return PRC_OK;
}

static uint8_t *encoder_window(prc_encoder *encoder)
{
    return encoder->storage;
}

static uint32_t hash4(const uint8_t *record)
{
    uint32_t value = read_u32le(record);

    value ^= value >> 16;
    value *= 0x7feb352du;
    value ^= value >> 15;
    value *= 0x846ca68bu;
    value ^= value >> 16;
    return value & (PRC_HASH_BUCKETS - 1u);
}

static size_t ring_index_from_back(const prc_encoder *encoder, size_t back)
{
    if (back > encoder->history_pos) {
        return PRC_WINDOW_BYTES - (back - encoder->history_pos);
    }
    return encoder->history_pos - back;
}

static size_t find_match(const prc_encoder *encoder, const uint8_t *record,
                         size_t length, uint32_t *back_out)
{
    const uint8_t *window = encoder->storage;
    uint64_t entry;
    uint64_t position;
    size_t back;
    size_t limit;
    size_t source;
    size_t matched = 0;

    if (length < 4 || encoder->history_len < 4) {
        return 0;
    }
    entry = encoder->hash_pos[hash4(record)];
    if (entry == 0) {
        return 0;
    }
    position = entry - 1;
    if (position >= encoder->total) {
        return 0;
    }
    back = (size_t)(encoder->total - position);
    if (back > encoder->history_len || back > UINT32_MAX) {
        return 0;
    }

    limit = length < back ? length : back;
    source = ring_index_from_back(encoder, back);
    while (matched < limit) {
        if (window[source] != record[matched]) {
            break;
        }
        matched++;
        source++;
        if (source == PRC_WINDOW_BYTES) {
            source = 0;
        }
    }
    if (matched < 4) {
        return 0;
    }
    *back_out = (uint32_t)back;
    return matched;
}

static void encoder_append_history(prc_encoder *encoder, const uint8_t *record,
                                   size_t length)
{
    uint8_t *window = encoder_window(encoder);
    size_t first = PRC_WINDOW_BYTES - encoder->history_pos;

    if (first > length) {
        first = length;
    }
    memcpy(window + encoder->history_pos, record, first);
    if (length > first) {
        memcpy(window, record + first, length - first);
    }
    encoder->history_pos += length;
    if (encoder->history_pos >= PRC_WINDOW_BYTES) {
        encoder->history_pos -= PRC_WINDOW_BYTES;
    }
    encoder->history_len += length;
    if (encoder->history_len > PRC_WINDOW_BYTES) {
        encoder->history_len = PRC_WINDOW_BYTES;
    }
    encoder->total += length;
}

prc_encoder *prc_encoder_create(void)
{
    const size_t payload = (size_t)PRC_WINDOW_BYTES;
    prc_encoder *encoder;

    if (payload > SIZE_MAX - sizeof(*encoder)) {
        return NULL;
    }
    encoder = (prc_encoder *)malloc(sizeof(*encoder) + payload);
    if (encoder == NULL) {
        return NULL;
    }
    memset(encoder->hash_pos, 0, sizeof(encoder->hash_pos));
    encoder->total = 0;
    encoder->history_len = 0;
    encoder->history_pos = 0;
    return encoder;
}

void prc_encoder_destroy(prc_encoder *encoder)
{
    free(encoder);
}

void prc_encoder_reset(prc_encoder *encoder)
{
    if (encoder == NULL) {
        return;
    }
    memset(encoder->hash_pos, 0, sizeof(encoder->hash_pos));
    encoder->total = 0;
    encoder->history_len = 0;
    encoder->history_pos = 0;
}

size_t prc_encoder_state_bytes(void)
{
    return encoder_state_payload();
}

size_t prc_encoder_allocated_bytes(void)
{
    return encoder_state_payload();
}

size_t prc_encode_bound(size_t record_length)
{
    if (record_length == 0 || record_length > PRC_MAX_RECORD_BYTES) {
        return 0;
    }
    return (size_t)PRC_FRAME_HEADER_BYTES + record_length;
}

prc_status prc_encoder_write(prc_encoder *encoder, const uint8_t *record,
                             size_t length, uint8_t *out, size_t out_capacity,
                             size_t *written)
{
    uint32_t back = 0;
    size_t matched;
    size_t literal;
    size_t required;
    uint32_t bucket;

    if (written != NULL) {
        *written = 0;
    }
    if (encoder == NULL || record == NULL || out == NULL ||
        length == 0 || length > PRC_MAX_RECORD_BYTES) {
        return PRC_ERR_ARGUMENT;
    }

    matched = find_match(encoder, record, length, &back);
    literal = length - matched;
    required = (size_t)PRC_FRAME_HEADER_BYTES + literal;
    if (out_capacity < required) {
        return PRC_ERR_ARGUMENT;
    }

    write_u16le(out, (uint16_t)length);
    write_u16le(out + 2, (uint16_t)matched);
    write_u32le(out + 4, back);
    if (literal != 0) {
        memcpy(out + PRC_FRAME_HEADER_BYTES, record + matched, literal);
    }

    if (length >= 4) {
        bucket = hash4(record);
        encoder->hash_pos[bucket] = encoder->total + 1;
    }
    encoder_append_history(encoder, record, length);
    if (written != NULL) {
        *written = required;
    }
    return PRC_OK;
}
