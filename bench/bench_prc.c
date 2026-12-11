#define _POSIX_C_SOURCE 200809L

#include "prc.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#if defined(__GLIBC__)
#include <malloc.h>
#endif

typedef struct {
    uint8_t *bytes;
    size_t *lengths;
    size_t *offsets;
    size_t count;
    size_t total;
} workload;

typedef struct {
    const workload *source;
    size_t next_record;
    size_t mismatches;
} verify_context;

static double now_seconds(void)
{
    struct timespec value;

    clock_gettime(CLOCK_MONOTONIC, &value);
    return (double)value.tv_sec + (double)value.tv_nsec / 1000000000.0;
}

static uint8_t common_byte(size_t position)
{
    uint32_t value = (uint32_t)position * 2654435761u;

    value ^= value >> 13;
    return (uint8_t)(value * 2246822519u >> 24);
}

static int make_workload(workload *result, size_t count, size_t target_bytes)
{
    size_t *lengths = (size_t *)calloc(count, sizeof(size_t));
    size_t *offsets = (size_t *)calloc(count, sizeof(size_t));
    size_t sum = 0;
    size_t i;
    size_t offset = 0;

    if (count == 0 || target_bytes < count * 128u ||
        target_bytes > count * (size_t)PRC_MAX_RECORD_BYTES) {
        return 0;
    }
    if (lengths == NULL || offsets == NULL) {
        free(lengths);
        free(offsets);
        return 0;
    }
    for (i = 0; i < count; i++) {
        lengths[i] = 170 + (i * 97u + 13u) % 78u;
        sum += lengths[i];
    }
    while (sum < target_bytes) {
        for (i = 0; i < count && sum < target_bytes; i++) {
            lengths[i]++;
            sum++;
        }
    }
    while (sum > target_bytes) {
        for (i = 0; i < count && sum > target_bytes; i++) {
            if (lengths[i] > 128) {
                lengths[i]--;
                sum--;
            }
        }
    }

    result->bytes = (uint8_t *)malloc(sum);
    result->lengths = lengths;
    result->offsets = offsets;
    result->count = count;
    result->total = sum;
    if (result->bytes == NULL) {
        free(result->lengths);
        free(result->offsets);
        memset(result, 0, sizeof(*result));
        return 0;
    }

    for (i = 0; i < count; i++) {
        size_t length = lengths[i];
        uint8_t *record = result->bytes + offset;
        size_t j;

        offsets[i] = offset;
        for (j = 0; j < length; j++) {
            record[j] = common_byte(j);
        }
        if (length >= 16) {
            uint64_t sequence = (uint64_t)i * 0x9e3779b97f4a7c15ull;
            memcpy(record + length - 16, &sequence, sizeof(sequence));
            memcpy(record + length - 8, &i, sizeof(i));
        }
        offset += length;
    }
    return 1;
}

static void free_workload(workload *value)
{
    free(value->bytes);
    free(value->lengths);
    free(value->offsets);
    memset(value, 0, sizeof(*value));
}

static int verify_cb(void *opaque, uint64_t sequence, const uint8_t *record,
                     size_t length)
{
    verify_context *context = (verify_context *)opaque;
    const workload *source = context->source;

    if (sequence != context->next_record ||
        context->next_record >= source->count) {
        context->mismatches++;
        return 1;
    }
    if (length != source->lengths[context->next_record] ||
        memcmp(record, source->bytes + source->offsets[context->next_record],
               length) != 0) {
        context->mismatches++;
        return 1;
    }
    context->next_record++;
    return 0;
}

static size_t usable_size(const void *allocation)
{
#if defined(__GLIBC__)
    return malloc_usable_size((void *)allocation);
#else
    (void)allocation;
    return 0;
#endif
}

typedef struct {
    uint8_t *bytes;
    size_t length;
    size_t capacity;
    size_t *frame_ends;
} encoded_stream;

static int encode_workload(const workload *source, encoded_stream *result,
                           double *seconds)
{
    prc_encoder *encoder = prc_encoder_create();
    uint8_t header[PRC_STREAM_HEADER_BYTES];
    uint8_t frame[PRC_FRAME_HEADER_BYTES + PRC_MAX_RECORD_BYTES];
    size_t capacity = PRC_STREAM_HEADER_BYTES;
    size_t position = PRC_STREAM_HEADER_BYTES;
    double started;
    size_t i;

    if (encoder == NULL) {
        return 0;
    }
    for (i = 0; i < source->count; i++) {
        capacity += prc_encode_bound(source->lengths[i]);
    }
    result->bytes = (uint8_t *)malloc(capacity);
    result->frame_ends =
        (size_t *)malloc((source->count + 1) * sizeof(size_t));
    if (result->bytes == NULL || result->frame_ends == NULL) {
        prc_encoder_destroy(encoder);
        return 0;
    }
    result->capacity = capacity;
    prc_stream_header(header);
    memcpy(result->bytes, header, sizeof(header));
    result->frame_ends[0] = position;

    started = now_seconds();
    for (i = 0; i < source->count; i++) {
        size_t written = 0;
        prc_status status =
            prc_encoder_write(encoder, source->bytes + source->offsets[i],
                              source->lengths[i], frame, sizeof(frame),
                              &written);
        if (status != PRC_OK || written > result->capacity - position) {
            free(result->bytes);
            free(result->frame_ends);
            memset(result, 0, sizeof(*result));
            prc_encoder_destroy(encoder);
            return 0;
        }
        memcpy(result->bytes + position, frame, written);
        position += written;
        result->frame_ends[i + 1] = position;
    }
    *seconds = now_seconds() - started;
    result->length = position;
    prc_encoder_destroy(encoder);
    return 1;
}

static void free_encoded(encoded_stream *value)
{
    free(value->bytes);
    free(value->frame_ends);
    memset(value, 0, sizeof(*value));
}

static int decode_whole(const encoded_stream *stream, const workload *source,
                        double *seconds)
{
    prc_decoder *decoder = prc_decoder_create();
    verify_context context = {source, 0, 0};
    size_t consumed = 0;
    prc_status status;
    double started;

    if (decoder == NULL) {
        return 0;
    }
    started = now_seconds();
    status = prc_decoder_feed(decoder, stream->bytes, stream->length, &consumed,
                              verify_cb, &context);
    if (status == PRC_OK) {
        status = prc_decoder_finish(decoder);
    }
    *seconds = now_seconds() - started;
    prc_decoder_destroy(decoder);
    return status == PRC_OK && consumed == stream->length &&
           context.next_record == source->count && context.mismatches == 0;
}

static int decode_single_byte(const encoded_stream *stream,
                              const workload *source, double *seconds)
{
    prc_decoder *decoder = prc_decoder_create();
    verify_context context = {source, 0, 0};
    prc_status status = PRC_OK;
    double started;
    size_t i;

    if (decoder == NULL) {
        return 0;
    }
    started = now_seconds();
    for (i = 0; i < stream->length; i++) {
        status = prc_decoder_feed_byte(decoder, stream->bytes[i], verify_cb,
                                       &context);
        if (status != PRC_OK) {
            break;
        }
    }
    if (status == PRC_OK) {
        status = prc_decoder_finish(decoder);
    }
    *seconds = now_seconds() - started;
    prc_decoder_destroy(decoder);
    return status == PRC_OK && context.next_record == source->count &&
           context.mismatches == 0;
}

static int decode_chunked(const encoded_stream *stream, const workload *source,
                          size_t chunk)
{
    prc_decoder *decoder = prc_decoder_create();
    verify_context context = {source, 0, 0};
    size_t offset = 0;

    if (decoder == NULL) {
        return 0;
    }
    while (offset < stream->length) {
        size_t amount = stream->length - offset;
        size_t consumed = 0;
        prc_status status;

        if (amount > chunk) {
            amount = chunk;
        }
        status = prc_decoder_feed(decoder, stream->bytes + offset, amount,
                                  &consumed, verify_cb, &context);
        if (status != PRC_OK || consumed != amount) {
            prc_decoder_destroy(decoder);
            return 0;
        }
        offset += amount;
    }
    if (prc_decoder_finish(decoder) != PRC_OK ||
        context.next_record != source->count || context.mismatches != 0) {
        prc_decoder_destroy(decoder);
        return 0;
    }
    prc_decoder_destroy(decoder);
    return 1;
}

static size_t complete_records_at_cut_bounded(const size_t *ends,
                                              size_t boundary_count,
                                              size_t cut, int *boundary)
{
    size_t low = 0;
    size_t high = boundary_count;

    while (low < high) {
        size_t middle = low + (high - low) / 2;
        if (ends[middle] <= cut) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    *boundary = low != 0 && ends[low - 1] == cut;
    return low == 0 ? 0 : low - 1;
}

static int check_half_record_delivery(const encoded_stream *stream,
                                      size_t count, size_t cuts_to_check,
                                      size_t *unexpected,
                                      size_t *half_deliveries,
                                      size_t *checked)
{
    prc_decoder *decoder = prc_decoder_create();
    size_t boundary_count = count + 1;
    size_t k;

    if (decoder == NULL) {
        return 0;
    }
    *unexpected = 0;
    *half_deliveries = 0;
    *checked = 0;
    for (k = 0; k < cuts_to_check; k++) {
        size_t record = (k * count) / cuts_to_check;
        size_t start = stream->frame_ends[record];
        size_t end = stream->frame_ends[record + 1];
        size_t span = end - start;
        size_t cut;
        size_t consumed = 0;
        size_t expected;
        size_t actual;
        int boundary;
        prc_status status;

        if (span <= 1) {
            cut = start;
        } else if ((k & 3u) == 0) {
            cut = start;
        } else if ((k & 3u) == 1) {
            cut = start + (span / 2);
        } else {
            cut = start + 1 + ((k * 2654435761u) % (span - 1));
        }
        expected = complete_records_at_cut_bounded(
            stream->frame_ends, boundary_count, cut, &boundary);
        prc_decoder_reset(decoder);
        status = prc_decoder_feed(decoder, stream->bytes, cut, &consumed, NULL,
                                  NULL);
        actual = prc_decoder_records(decoder);
        if (status != PRC_OK || consumed != cut || actual != expected) {
            (*unexpected)++;
            if (actual > expected) {
                (*half_deliveries)++;
            }
        }
        (*checked)++;
    }
    prc_decoder_destroy(decoder);
    return 1;
}

static int write_report(const char *path, int pass, size_t encoded_bytes,
                        size_t limit, size_t connection_state,
                        size_t malloc_usable, int memory_ok, size_t records,
                        size_t mismatches, double single_consistency,
                        double weighted_consistency, size_t cuts_checked,
                        size_t unexpected, size_t half_deliveries,
                        size_t input_bytes, double encode_seconds,
                        double whole_seconds, double single_seconds)
{
    FILE *file;
    double encode_rate;
    double whole_rate;
    double single_rate;
    double ratio;
    int throughput_ok;

    encode_rate = input_bytes / (1024.0 * 1024.0) / encode_seconds;
    whole_rate = input_bytes / (1024.0 * 1024.0) / whole_seconds;
    single_rate = input_bytes / (1024.0 * 1024.0) / single_seconds;
    ratio = whole_seconds / single_seconds;
    throughput_ok = ratio >= 0.80;

    file = fopen(path, "w");
    if (file == NULL) {
        return 0;
    }
    fprintf(file, "{\n");
    fprintf(file, "  \"format\": \"PRC1\",\n");
    fprintf(file, "  \"status\": \"%s\",\n", pass ? "pass" : "fail");
    fprintf(file, "  \"encoded_workload_bytes\": %zu,\n", encoded_bytes);
    fprintf(file, "  \"budgets\": {\n");
    fprintf(file, "    \"limit_bytes\": %zu,\n", limit);
    fprintf(file, "    \"connection_state_bytes\": %zu,\n",
            connection_state);
    fprintf(file, "    \"malloc_usable_bytes\": %zu,\n", malloc_usable);
    fprintf(file, "    \"within_limit\": %s\n", memory_ok ? "true" : "false");
    fprintf(file, "  },\n");
    fprintf(file, "  \"consistency\": {\n");
    fprintf(file, "    \"record_comparisons\": %zu,\n", records);
    fprintf(file, "    \"mismatches\": %zu,\n", mismatches);
    fprintf(file, "    \"single_byte_vs_whole_percent\": %.1f,\n",
            single_consistency);
    fprintf(file, "    \"weighted_consistency_percent\": %.1f\n",
            weighted_consistency);
    fprintf(file, "  },\n");
    fprintf(file, "  \"half_record_delivery\": {\n");
    fprintf(file, "    \"prefix_cuts_checked\": %zu,\n", cuts_checked);
    fprintf(file, "    \"unexpected_deliveries\": %zu,\n", unexpected);
    fprintf(file, "    \"half_record_deliveries\": %zu\n", half_deliveries);
    fprintf(file, "  },\n");
    fprintf(file, "  \"throughput\": {\n");
    fprintf(file, "    \"benchmark_records\": %zu,\n", records);
    fprintf(file, "    \"benchmark_input_bytes\": %zu,\n", input_bytes);
    fprintf(file, "    \"encode_mib_per_second\": %.6f,\n", encode_rate);
    fprintf(file, "    \"decode_whole_mib_per_second\": %.6f,\n", whole_rate);
    fprintf(file, "    \"decode_single_byte_mib_per_second\": %.6f,\n",
            single_rate);
    fprintf(file, "    \"single_byte_to_whole_ratio\": %.6f,\n", ratio);
    fprintf(file, "    \"allowed_degradation_percent\": 20,\n");
    fprintf(file, "    \"minimum_floor_met\": %s\n",
            throughput_ok ? "true" : "false");
    fprintf(file, "  }\n");
    fprintf(file, "}\n");
    fclose(file);
    return 1;
}

static int parse_size_argument(const char *text, size_t *value)
{
    char *end = NULL;
    unsigned long long parsed = strtoull(text, &end, 10);

    if (text[0] == '\0' || end == NULL || *end != '\0' || parsed == 0) {
        return 0;
    }
    *value = (size_t)parsed;
    return (unsigned long long)*value == parsed;
}

int main(int argc, char **argv)
{
    const size_t default_records = 20000;
    const size_t default_input_bytes = 4176171;
    const size_t default_cuts = 5448;
    const size_t limit = PRC_MAX_CONNECTION_BYTES;
    size_t record_count = default_records;
    size_t input_bytes = default_input_bytes;
    size_t cuts_to_check = default_cuts;
    size_t rounds = 7;
    const char *json_path = NULL;
    workload source = {0};
    encoded_stream encoded = {0};
    double encode_seconds = 0.0;
    double whole_seconds = 1e100;
    double single_seconds = 1e100;
    int whole_ok = 0;
    int single_ok = 0;
    int chunks_ok = 1;
    size_t consistency_checks = 0;
    size_t consistency_passes = 0;
    size_t mismatches;
    size_t unexpected = 0;
    size_t half_deliveries = 0;
    size_t cuts_checked = 0;
    size_t decoder_state;
    size_t decoder_usable;
    size_t encoder_state;
    int memory_ok;
    int pass;
    int argument;
    size_t round;

    for (argument = 1; argument < argc; argument++) {
        if (strcmp(argv[argument], "--json") == 0 && argument + 1 < argc) {
            json_path = argv[++argument];
        } else if (strcmp(argv[argument], "--records") == 0 &&
                   argument + 1 < argc) {
            if (!parse_size_argument(argv[++argument], &record_count)) {
                fprintf(stderr, "invalid --records\n");
                return 2;
            }
        } else if (strcmp(argv[argument], "--input-bytes") == 0 &&
                   argument + 1 < argc) {
            if (!parse_size_argument(argv[++argument], &input_bytes)) {
                fprintf(stderr, "invalid --input-bytes\n");
                return 2;
            }
        } else if (strcmp(argv[argument], "--cuts") == 0 &&
                   argument + 1 < argc) {
            if (!parse_size_argument(argv[++argument], &cuts_to_check)) {
                fprintf(stderr, "invalid --cuts\n");
                return 2;
            }
        } else if (strcmp(argv[argument], "--rounds") == 0 &&
                   argument + 1 < argc) {
            if (!parse_size_argument(argv[++argument], &rounds)) {
                fprintf(stderr, "invalid --rounds\n");
                return 2;
            }
        } else {
            fprintf(stderr,
                    "usage: %s [--records N] [--input-bytes N] "
                    "[--cuts N] [--rounds N] [--json PATH]\n",
                    argv[0]);
            return 2;
        }
    }
    if (!make_workload(&source, record_count, input_bytes)) {
        fprintf(stderr, "workload allocation failed\n");
        return 1;
    }
    if (!encode_workload(&source, &encoded, &encode_seconds)) {
        fprintf(stderr, "encode failed\n");
        free_workload(&source);
        return 1;
    }

    if (!decode_whole(&encoded, &source, &whole_seconds)) {
        whole_ok = 0;
    } else {
        whole_ok = 1;
        whole_seconds = 1e100;
        for (round = 0; round < rounds; round++) {
            double elapsed;
            if (!decode_whole(&encoded, &source, &elapsed)) {
                whole_ok = 0;
                break;
            }
            if (elapsed < whole_seconds) {
                whole_seconds = elapsed;
            }
        }
    }
    if (whole_ok && !decode_single_byte(&encoded, &source, &single_seconds)) {
        single_ok = 0;
    } else if (whole_ok) {
        single_ok = 1;
        single_seconds = 1e100;
        for (round = 0; round < rounds; round++) {
            double elapsed;
            if (!decode_single_byte(&encoded, &source, &elapsed)) {
                single_ok = 0;
                break;
            }
            if (elapsed < single_seconds) {
                single_seconds = elapsed;
            }
        }
    }

    {
        static const size_t chunks[] = {2, 3, 5, 7, 31, 4096};
        size_t i;
        for (i = 0; i < sizeof(chunks) / sizeof(chunks[0]); i++) {
            consistency_checks++;
            if (decode_chunked(&encoded, &source, chunks[i])) {
                consistency_passes++;
            } else {
                chunks_ok = 0;
            }
        }
    }

    if (!check_half_record_delivery(&encoded, record_count, cuts_to_check,
                                    &unexpected, &half_deliveries,
                                    &cuts_checked)) {
        fprintf(stderr, "half-record check failed to start\n");
        free_encoded(&encoded);
        free_workload(&source);
        return 1;
    }

    {
        prc_decoder *decoder = prc_decoder_create();
        prc_encoder *encoder = prc_encoder_create();
        if (decoder == NULL || encoder == NULL) {
            fprintf(stderr, "memory probe allocation failed\n");
            prc_decoder_destroy(decoder);
            prc_encoder_destroy(encoder);
            free_encoded(&encoded);
            free_workload(&source);
            return 1;
        }
        decoder_state = prc_decoder_allocated_bytes();
        decoder_usable = usable_size(decoder);
        if (decoder_usable == 0) {
            decoder_usable = decoder_state;
        }
        encoder_state = prc_encoder_allocated_bytes();
        memory_ok = decoder_state <= limit && decoder_usable <= limit &&
                    encoder_state <= limit;
        prc_decoder_destroy(decoder);
        prc_encoder_destroy(encoder);
    }

    mismatches = (whole_ok && single_ok && chunks_ok) ? 0 : 1;
    pass = memory_ok && mismatches == 0 && unexpected == 0 &&
           half_deliveries == 0 && cuts_checked == cuts_to_check &&
           whole_seconds < 1e99 && single_seconds < 1e99 &&
           (whole_seconds / single_seconds) >= 0.80;

    if (json_path != NULL) {
        if (!write_report(
                json_path, pass, encoded.length, limit, decoder_state,
                decoder_usable, memory_ok, record_count, mismatches,
                single_ok ? 100.0 : 0.0,
                consistency_checks == 0
                    ? 0.0
                    : 100.0 * (double)consistency_passes / consistency_checks,
                cuts_checked, unexpected, half_deliveries, source.total,
                encode_seconds, whole_seconds, single_seconds)) {
            fprintf(stderr, "could not write %s\n", json_path);
            pass = 0;
        }
    }

    printf("records=%zu input=%zu encoded=%zu\n", record_count, source.total,
           encoded.length);
    printf("consistency=%s whole=%s single-byte=%s chunks=%s\n",
           mismatches == 0 ? "100%" : "failed",
           whole_ok ? "ok" : "failed", single_ok ? "ok" : "failed",
           chunks_ok ? "ok" : "failed");
    printf("half-record cuts=%zu unexpected=%zu delivered=%zu\n", cuts_checked,
           unexpected, half_deliveries);
    printf("memory decoder=%zu usable=%zu encoder=%zu limit=%zu\n",
           decoder_state, decoder_usable, encoder_state, limit);
    printf("encode=%.2f MiB/s whole=%.2f MiB/s single-byte=%.2f MiB/s "
           "ratio=%.3f\n",
           source.total / (1024.0 * 1024.0) / encode_seconds,
           source.total / (1024.0 * 1024.0) / whole_seconds,
           source.total / (1024.0 * 1024.0) / single_seconds,
           whole_seconds / single_seconds);
    printf("status=%s\n", pass ? "pass" : "fail");

    free_encoded(&encoded);
    free_workload(&source);
    return pass ? 0 : 1;
}
