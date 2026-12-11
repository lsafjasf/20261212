#include "prc.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(condition)                                                     \
    do {                                                                     \
        if (!(condition)) {                                                  \
            fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, \
                    #condition);                                             \
            return 1;                                                        \
        }                                                                    \
    } while (0)

typedef struct {
    uint8_t *data;
    size_t length;
    size_t capacity;
} byte_buffer;

typedef struct {
    uint8_t *data;
    size_t length;
    size_t capacity;
    size_t *lengths;
    size_t count;
    size_t lengths_capacity;
    int bad_sequence;
} capture;

static int buffer_reserve(byte_buffer *buffer, size_t extra)
{
    size_t needed = buffer->length + extra;
    size_t capacity;
    uint8_t *next;

    if (needed <= buffer->capacity) {
        return 1;
    }
    capacity = buffer->capacity == 0 ? 4096 : buffer->capacity;
    while (capacity < needed) {
        if (capacity > SIZE_MAX / 2) {
            return 0;
        }
        capacity *= 2;
    }
    next = (uint8_t *)realloc(buffer->data, capacity);
    if (next == NULL) {
        return 0;
    }
    buffer->data = next;
    buffer->capacity = capacity;
    return 1;
}

static int buffer_append(byte_buffer *buffer, const void *data, size_t length)
{
    if (!buffer_reserve(buffer, length)) {
        return 0;
    }
    if (length != 0) {
        memcpy(buffer->data + buffer->length, data, length);
    }
    buffer->length += length;
    return 1;
}

static void buffer_free(byte_buffer *buffer)
{
    free(buffer->data);
    memset(buffer, 0, sizeof(*buffer));
}

static int capture_cb(void *opaque, uint64_t sequence, const uint8_t *record,
                      size_t length)
{
    capture *result = (capture *)opaque;
    size_t *next;

    if (sequence != result->count) {
        result->bad_sequence = 1;
    }
    if (result->count == result->lengths_capacity) {
        size_t capacity =
            result->lengths_capacity == 0 ? 64 : result->lengths_capacity * 2;
        next = (size_t *)realloc(result->lengths, capacity * sizeof(size_t));
        if (next == NULL) {
            return 1;
        }
        result->lengths = next;
        result->lengths_capacity = capacity;
    }
    {
        byte_buffer bytes = {result->data, result->length, result->capacity};
        if (!buffer_append(&bytes, record, length)) {
            return 1;
        }
        result->data = bytes.data;
        result->length = bytes.length;
        result->capacity = bytes.capacity;
    }
    result->lengths[result->count++] = length;
    return 0;
}

static void capture_free(capture *result)
{
    free(result->data);
    free(result->lengths);
    memset(result, 0, sizeof(*result));
}

static int capture_matches(const capture *result, const uint8_t *records,
                           const size_t *lengths, size_t count)
{
    size_t offset = 0;
    size_t i;

    if (result->bad_sequence || result->count != count) {
        return 0;
    }
    for (i = 0; i < count; i++) {
        if (result->lengths[i] != lengths[i] ||
            memcmp(result->data + offset, records + offset, lengths[i]) != 0) {
            return 0;
        }
        offset += lengths[i];
    }
    return offset == result->length;
}

static int encode_records(byte_buffer *encoded, const uint8_t *records,
                          const size_t *lengths, size_t count)
{
    prc_encoder *encoder = prc_encoder_create();
    uint8_t header[PRC_STREAM_HEADER_BYTES];
    uint8_t frame[PRC_FRAME_HEADER_BYTES + PRC_MAX_RECORD_BYTES];
    size_t offset = 0;
    size_t i;

    CHECK(encoder != NULL);
    CHECK(prc_stream_header(header) == PRC_STREAM_HEADER_BYTES);
    CHECK(buffer_append(encoded, header, sizeof(header)));
    for (i = 0; i < count; i++) {
        size_t written = 0;
        prc_status status =
            prc_encoder_write(encoder, records + offset, lengths[i], frame,
                              sizeof(frame), &written);
        CHECK(status == PRC_OK);
        CHECK(written == prc_encode_bound(lengths[i]) ||
              written <= prc_encode_bound(lengths[i]));
        CHECK(buffer_append(encoded, frame, written));
        offset += lengths[i];
    }
    prc_encoder_destroy(encoder);
    return 0;
}

static uint64_t next_random(uint64_t *state)
{
    uint64_t value = *state;

    value ^= value << 13;
    value ^= value >> 7;
    value ^= value << 17;
    *state = value;
    return value;
}

static int make_workload(byte_buffer *records, size_t **lengths_out,
                         size_t count, size_t minimum, size_t span)
{
    size_t *lengths = (size_t *)calloc(count, sizeof(size_t));
    uint64_t random_state = 0x9e3779b97f4a7c15ull;
    size_t i;

    CHECK(lengths != NULL);
    for (i = 0; i < count; i++) {
        size_t length = minimum + (size_t)((i * 73u + 19u) % span);
        uint8_t *record = (uint8_t *)malloc(length);
        size_t j;

        CHECK(record != NULL);
        for (j = 0; j < length; j++) {
            record[j] = (uint8_t)(j * 31u + i * 17u);
        }
        if (length >= 32) {
            memcpy(record, "record-common-prefix-0123456789abcdef", 32);
            record[24] = (uint8_t)i;
            record[25] = (uint8_t)(i >> 8);
            record[26] = (uint8_t)(i >> 16);
            record[27] = (uint8_t)(i >> 24);
        }
        for (j = 32; j < length; j += 11) {
            record[j] ^= (uint8_t)next_random(&random_state);
        }
        CHECK(buffer_append(records, record, length));
        free(record);
        lengths[i] = length;
    }
    *lengths_out = lengths;
    return 0;
}

static int decode_in_chunks(const uint8_t *encoded, size_t encoded_length,
                            size_t chunk, capture *result)
{
    prc_decoder *decoder = prc_decoder_create();
    size_t offset = 0;

    CHECK(decoder != NULL);
    while (offset < encoded_length) {
        size_t amount = encoded_length - offset;
        size_t consumed = 0;
        prc_status status;

        if (chunk != 0 && amount > chunk) {
            amount = chunk;
        }
        status = prc_decoder_feed(decoder, encoded + offset, amount, &consumed,
                                  capture_cb, result);
        CHECK(status == PRC_OK);
        CHECK(consumed == amount);
        offset += amount;
    }
    CHECK(prc_decoder_finish(decoder) == PRC_OK);
    prc_decoder_destroy(decoder);
    return 0;
}

static int test_roundtrip_all_chunk_sizes(void)
{
    static const size_t chunks[] = {0, 1, 2, 3, 4, 5, 7, 8,
                                    9, 15, 16, 31, 127, 1024};
    byte_buffer records = {0};
    byte_buffer encoded = {0};
    size_t *lengths = NULL;
    size_t count = 96;
    size_t chunk_index;

    CHECK(make_workload(&records, &lengths, count, 12, 701) == 0);
    CHECK(encode_records(&encoded, records.data, lengths, count) == 0);
    for (chunk_index = 0; chunk_index < sizeof(chunks) / sizeof(chunks[0]);
         chunk_index++) {
        capture result = {0};
        CHECK(decode_in_chunks(encoded.data, encoded.length,
                               chunks[chunk_index], &result) == 0);
        CHECK(capture_matches(&result, records.data, lengths, count));
        capture_free(&result);
    }
    buffer_free(&records);
    buffer_free(&encoded);
    free(lengths);
    return 0;
}

static int test_inline_byte_path(void)
{
    byte_buffer records = {0};
    byte_buffer encoded = {0};
    size_t *lengths = NULL;
    size_t count = 80;
    prc_decoder *decoder;
    capture whole = {0};
    capture single = {0};
    size_t i;

    CHECK(make_workload(&records, &lengths, count, 9, 1500) == 0);
    CHECK(encode_records(&encoded, records.data, lengths, count) == 0);
    CHECK(decode_in_chunks(encoded.data, encoded.length, 0, &whole) == 0);

    decoder = prc_decoder_create();
    CHECK(decoder != NULL);
    for (i = 0; i < encoded.length; i++) {
        CHECK(prc_decoder_feed_byte(decoder, encoded.data[i], capture_cb,
                                    &single) == PRC_OK);
    }
    CHECK(prc_decoder_finish(decoder) == PRC_OK);
    prc_decoder_destroy(decoder);
    CHECK(capture_matches(&single, records.data, lengths, count));
    CHECK(whole.count == single.count && whole.length == single.length);
    CHECK(memcmp(whole.data, single.data, whole.length) == 0);

    capture_free(&whole);
    capture_free(&single);
    buffer_free(&records);
    buffer_free(&encoded);
    free(lengths);
    return 0;
}

static int test_every_two_way_split(void)
{
    byte_buffer records = {0};
    byte_buffer encoded = {0};
    size_t *lengths = NULL;
    size_t count = 7;
    size_t cut;

    CHECK(make_workload(&records, &lengths, count, 33, 900) == 0);
    CHECK(encode_records(&encoded, records.data, lengths, count) == 0);
    for (cut = 0; cut <= encoded.length; cut++) {
        prc_decoder *decoder = prc_decoder_create();
        capture result = {0};
        size_t consumed = 0;

        CHECK(decoder != NULL);
        CHECK(prc_decoder_feed(decoder, encoded.data, cut, &consumed,
                               capture_cb, &result) == PRC_OK);
        CHECK(consumed == cut);
        CHECK(prc_decoder_feed(decoder, encoded.data + cut,
                               encoded.length - cut, &consumed, capture_cb,
                               &result) == PRC_OK);
        CHECK(consumed == encoded.length - cut);
        CHECK(prc_decoder_finish(decoder) == PRC_OK);
        CHECK(capture_matches(&result, records.data, lengths, count));
        capture_free(&result);
        prc_decoder_destroy(decoder);
    }
    buffer_free(&records);
    buffer_free(&encoded);
    free(lengths);
    return 0;
}

static int test_random_chunk_sequences(void)
{
    byte_buffer records = {0};
    byte_buffer encoded = {0};
    size_t *lengths = NULL;
    size_t count = 120;
    uint64_t random_state = 0x243f6a8885a308d3ull;
    size_t trial;

    CHECK(make_workload(&records, &lengths, count, 1, 2200) == 0);
    CHECK(encode_records(&encoded, records.data, lengths, count) == 0);
    for (trial = 0; trial < 200; trial++) {
        prc_decoder *decoder = prc_decoder_create();
        capture result = {0};
        size_t offset = 0;

        CHECK(decoder != NULL);
        while (offset < encoded.length) {
            size_t amount =
                1 + (size_t)(next_random(&random_state) % 1500u);
            size_t consumed = 0;

            if (amount > encoded.length - offset) {
                amount = encoded.length - offset;
            }
            CHECK(prc_decoder_feed(decoder, encoded.data + offset, amount,
                                   &consumed, capture_cb, &result) == PRC_OK);
            CHECK(consumed == amount);
            offset += amount;
        }
        CHECK(prc_decoder_finish(decoder) == PRC_OK);
        CHECK(capture_matches(&result, records.data, lengths, count));
        capture_free(&result);
        prc_decoder_destroy(decoder);
    }
    buffer_free(&records);
    buffer_free(&encoded);
    free(lengths);
    return 0;
}

static int test_random_record_contents(void)
{
    byte_buffer records = {0};
    byte_buffer encoded = {0};
    size_t *lengths = (size_t *)calloc(300, sizeof(size_t));
    uint64_t random_state = 0x13198a2e03707344ull;
    size_t i;

    CHECK(lengths != NULL);
    for (i = 0; i < 300; i++) {
        size_t length = 1 + (size_t)(next_random(&random_state) % 8192u);
        size_t j;
        uint8_t byte = 0;

        lengths[i] = length;
        for (j = 0; j < length; j++) {
            if ((j & 7u) == 0) {
                byte = (uint8_t)next_random(&random_state);
            }
            CHECK(buffer_append(&records, &byte, 1));
        }
    }
    CHECK(encode_records(&encoded, records.data, lengths, 300) == 0);
    {
        capture whole = {0};
        capture single = {0};
        CHECK(decode_in_chunks(encoded.data, encoded.length, 0, &whole) == 0);
        CHECK(capture_matches(&whole, records.data, lengths, 300));
        CHECK(decode_in_chunks(encoded.data, encoded.length, 1, &single) == 0);
        CHECK(capture_matches(&single, records.data, lengths, 300));
        capture_free(&whole);
        capture_free(&single);
    }
    buffer_free(&records);
    buffer_free(&encoded);
    free(lengths);
    return 0;
}

static int test_maximum_record_boundary(void)
{
    const size_t length = PRC_MAX_RECORD_BYTES;
    const size_t count = 2;
    size_t *lengths = (size_t *)malloc(count * sizeof(size_t));
    uint8_t *records = (uint8_t *)malloc(length * count);
    byte_buffer encoded = {0};
    uint64_t random_state = 0xa4093822299f31d0ull;
    size_t i;

    CHECK(lengths != NULL && records != NULL);
    for (i = 0; i < length; i++) {
        records[i] = (uint8_t)next_random(&random_state);
    }
    memcpy(records + length, records, length);
    lengths[0] = length;
    lengths[1] = length;
    CHECK(prc_encode_bound(PRC_MAX_RECORD_BYTES) ==
          PRC_FRAME_HEADER_BYTES + PRC_MAX_RECORD_BYTES);
    CHECK(prc_encode_bound((size_t)PRC_MAX_RECORD_BYTES + 1) == 0);
    CHECK(encode_records(&encoded, records, lengths, count) == 0);
    CHECK(encoded.length == PRC_STREAM_HEADER_BYTES +
                                 PRC_FRAME_HEADER_BYTES + length +
                                 PRC_FRAME_HEADER_BYTES);
    {
        capture result = {0};
        CHECK(decode_in_chunks(encoded.data, encoded.length, 1, &result) == 0);
        CHECK(capture_matches(&result, records, lengths, count));
        capture_free(&result);
    }
    buffer_free(&encoded);
    free(records);
    free(lengths);
    return 0;
}

static size_t complete_frames_at_cut(const uint8_t *encoded,
                                     size_t encoded_length, size_t cut,
                                     int *is_boundary)
{
    size_t position = PRC_STREAM_HEADER_BYTES;
    size_t complete = 0;

    *is_boundary = cut == PRC_STREAM_HEADER_BYTES;
    if (cut < PRC_STREAM_HEADER_BYTES) {
        return 0;
    }
    while (position + PRC_FRAME_HEADER_BYTES <= encoded_length &&
           position + PRC_FRAME_HEADER_BYTES <= cut) {
        uint16_t record_length =
            (uint16_t)(encoded[position] | ((uint16_t)encoded[position + 1] << 8));
        uint16_t match_length = (uint16_t)(
            encoded[position + 2] | ((uint16_t)encoded[position + 3] << 8));
        size_t frame_end =
            position + PRC_FRAME_HEADER_BYTES + record_length - match_length;

        if (frame_end > encoded_length || frame_end > cut) {
            break;
        }
        position = frame_end;
        complete++;
        if (position == cut) {
            *is_boundary = 1;
        }
    }
    return complete;
}

static int test_no_half_record_delivery(void)
{
    byte_buffer records = {0};
    byte_buffer encoded = {0};
    size_t *lengths = NULL;
    size_t count = 11;
    size_t cut;

    CHECK(make_workload(&records, &lengths, count, 17, 613) == 0);
    CHECK(encode_records(&encoded, records.data, lengths, count) == 0);
    for (cut = 0; cut <= encoded.length; cut++) {
        prc_decoder *decoder = prc_decoder_create();
        capture result = {0};
        size_t consumed = 0;
        size_t expected;
        int boundary;
        prc_status finish;

        CHECK(decoder != NULL);
        expected =
            complete_frames_at_cut(encoded.data, encoded.length, cut, &boundary);
        CHECK(prc_decoder_feed(decoder, encoded.data, cut, &consumed,
                               capture_cb, &result) == PRC_OK);
        CHECK(consumed == cut);
        CHECK(!result.bad_sequence);
        CHECK(result.count == expected);
        finish = prc_decoder_finish(decoder);
        CHECK(finish == (boundary ? PRC_OK : PRC_ERR_TRUNCATED));
        capture_free(&result);
        prc_decoder_destroy(decoder);
    }
    buffer_free(&records);
    buffer_free(&encoded);
    free(lengths);
    return 0;
}

static int test_window_wrap_and_full_record_backref(void)
{
    const size_t count = 40;
    const size_t record_length = 60000;
    size_t *lengths = (size_t *)malloc(count * sizeof(size_t));
    uint8_t *records = (uint8_t *)malloc(count * record_length);
    byte_buffer encoded = {0};
    size_t i;

    CHECK(lengths != NULL && records != NULL);
    for (i = 0; i < record_length; i++) {
        records[i] = (uint8_t)((i * 29u + 7u) ^ (i >> 8));
    }
    for (i = 0; i < count; i++) {
        memcpy(records + i * record_length, records, record_length);
        lengths[i] = record_length;
    }
    CHECK(encode_records(&encoded, records, lengths, count) == 0);
    CHECK(encoded.length < PRC_STREAM_HEADER_BYTES + record_length +
                               count * (PRC_FRAME_HEADER_BYTES + 64));
    {
        capture whole = {0};
        capture single = {0};
        CHECK(decode_in_chunks(encoded.data, encoded.length, 0, &whole) == 0);
        CHECK(capture_matches(&whole, records, lengths, count));
        CHECK(decode_in_chunks(encoded.data, encoded.length, 1, &single) == 0);
        CHECK(capture_matches(&single, records, lengths, count));
        capture_free(&whole);
        capture_free(&single);
    }
    buffer_free(&encoded);
    free(records);
    free(lengths);
    return 0;
}

static int test_memory_budget(void)
{
    prc_decoder *decoder = prc_decoder_create();
    prc_encoder *encoder = prc_encoder_create();

    CHECK(decoder != NULL && encoder != NULL);
    CHECK(prc_decoder_allocated_bytes() <= PRC_MAX_CONNECTION_BYTES);
    CHECK(prc_encoder_allocated_bytes() <= PRC_MAX_CONNECTION_BYTES);
    CHECK(prc_decoder_state_bytes() <= PRC_MAX_CONNECTION_BYTES);
    CHECK(prc_encoder_state_bytes() <= PRC_MAX_CONNECTION_BYTES);
    prc_decoder_destroy(decoder);
    prc_encoder_destroy(encoder);
    return 0;
}

static void put_u16(uint8_t *out, uint16_t value)
{
    out[0] = (uint8_t)value;
    out[1] = (uint8_t)(value >> 8);
}

static void put_u32(uint8_t *out, uint32_t value)
{
    out[0] = (uint8_t)value;
    out[1] = (uint8_t)(value >> 8);
    out[2] = (uint8_t)(value >> 16);
    out[3] = (uint8_t)(value >> 24);
}

static int expect_header_error(size_t offset, uint8_t value, prc_status wanted)
{
    uint8_t bytes[PRC_STREAM_HEADER_BYTES];
    prc_decoder *decoder = prc_decoder_create();
    size_t consumed = 0;

    CHECK(decoder != NULL);
    prc_stream_header(bytes);
    bytes[offset] = value;
    CHECK(prc_decoder_feed(decoder, bytes, sizeof(bytes), &consumed, NULL,
                           NULL) == wanted);
    CHECK(consumed == sizeof(bytes));
    prc_decoder_destroy(decoder);
    return 0;
}

static int test_header_validation(void)
{
    CHECK(expect_header_error(0, 'X', PRC_ERR_MAGIC) == 0);
    CHECK(expect_header_error(4, 2, PRC_ERR_VERSION) == 0);
    CHECK(expect_header_error(5, 1, PRC_ERR_FLAGS) == 0);
    return 0;
}

static int expect_frame_error(uint16_t record_length, uint16_t match_length,
                              uint32_t back, prc_status wanted)
{
    uint8_t bytes[PRC_STREAM_HEADER_BYTES + PRC_FRAME_HEADER_BYTES];
    prc_decoder *decoder = prc_decoder_create();
    size_t consumed = 0;

    CHECK(decoder != NULL);
    prc_stream_header(bytes);
    put_u16(bytes + PRC_STREAM_HEADER_BYTES, record_length);
    put_u16(bytes + PRC_STREAM_HEADER_BYTES + 2, match_length);
    put_u32(bytes + PRC_STREAM_HEADER_BYTES + 4, back);
    CHECK(prc_decoder_feed(decoder, bytes, sizeof(bytes), &consumed, NULL,
                           NULL) == wanted);
    CHECK(consumed == sizeof(bytes));
    prc_decoder_destroy(decoder);
    return 0;
}

static int test_frame_validation(void)
{
    CHECK(expect_frame_error(0, 0, 0, PRC_ERR_RECORD_LENGTH) == 0);
    CHECK(expect_frame_error(10, 11, 0, PRC_ERR_MATCH) == 0);
    CHECK(expect_frame_error(10, 0, 1, PRC_ERR_BACKREF) == 0);
    CHECK(expect_frame_error(10, 5, 4, PRC_ERR_BACKREF) == 0);
    CHECK(expect_frame_error(10, 5, 100, PRC_ERR_BACKREF) == 0);
    return 0;
}

static int abort_cb(void *opaque, uint64_t sequence, const uint8_t *record,
                    size_t length)
{
    (void)opaque;
    (void)sequence;
    (void)record;
    (void)length;
    return 1;
}

static int test_truncation_and_callback_abort(void)
{
    byte_buffer records = {0};
    byte_buffer encoded = {0};
    size_t *lengths = NULL;
    prc_decoder *decoder;
    size_t consumed = 0;
    capture result = {0};

    CHECK(make_workload(&records, &lengths, 3, 50, 100) == 0);
    CHECK(encode_records(&encoded, records.data, lengths, 3) == 0);

    decoder = prc_decoder_create();
    CHECK(decoder != NULL);
    CHECK(prc_decoder_feed(decoder, encoded.data, 4, &consumed, capture_cb,
                           &result) == PRC_OK);
    CHECK(prc_decoder_finish(decoder) == PRC_ERR_TRUNCATED);
    prc_decoder_destroy(decoder);
    capture_free(&result);

    decoder = prc_decoder_create();
    CHECK(decoder != NULL);
    CHECK(prc_decoder_feed(decoder, encoded.data, encoded.length - 1,
                           &consumed, capture_cb, &result) == PRC_OK);
    CHECK(prc_decoder_finish(decoder) == PRC_ERR_TRUNCATED);
    CHECK(result.count == 2);
    prc_decoder_destroy(decoder);
    capture_free(&result);

    decoder = prc_decoder_create();
    CHECK(decoder != NULL);
    CHECK(prc_decoder_feed(decoder, encoded.data, encoded.length, &consumed,
                           abort_cb, NULL) == PRC_ERR_CALLBACK);
    prc_decoder_destroy(decoder);

    buffer_free(&records);
    buffer_free(&encoded);
    free(lengths);
    return 0;
}

static int test_reset_after_error(void)
{
    uint8_t bad[PRC_STREAM_HEADER_BYTES];
    uint8_t good[PRC_STREAM_HEADER_BYTES];
    prc_decoder *decoder = prc_decoder_create();
    size_t consumed = 0;

    CHECK(decoder != NULL);
    prc_stream_header(bad);
    bad[0] = 'X';
    prc_stream_header(good);
    CHECK(prc_decoder_feed(decoder, bad, sizeof(bad), &consumed, NULL, NULL) ==
          PRC_ERR_MAGIC);
    CHECK(prc_decoder_feed(decoder, good, sizeof(good), &consumed, NULL,
                           NULL) == PRC_ERR_MAGIC);
    prc_decoder_reset(decoder);
    CHECK(prc_decoder_feed(decoder, good, sizeof(good), &consumed, NULL,
                           NULL) == PRC_OK);
    CHECK(prc_decoder_finish(decoder) == PRC_OK);
    prc_decoder_destroy(decoder);
    return 0;
}

int main(void)
{
    int (*tests[])(void) = {
        test_roundtrip_all_chunk_sizes,
        test_inline_byte_path,
        test_every_two_way_split,
        test_random_chunk_sequences,
        test_random_record_contents,
        test_maximum_record_boundary,
        test_no_half_record_delivery,
        test_window_wrap_and_full_record_backref,
        test_memory_budget,
        test_header_validation,
        test_frame_validation,
        test_truncation_and_callback_abort,
        test_reset_after_error,
    };
    size_t i;

    for (i = 0; i < sizeof(tests) / sizeof(tests[0]); i++) {
        if (tests[i]() != 0) {
            fprintf(stderr, "test %zu failed\n", i);
            return 1;
        }
    }
    printf("ok: %zu tests\n", sizeof(tests) / sizeof(tests[0]));
    return 0;
}
