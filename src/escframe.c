#include "escframe.h"

enum esc_state { ST_NORMAL = 0, ST_ESCAPED = 1 };

void esc_decoder_init(esc_decoder_t *d, uint8_t *buf, size_t cap) {
    d->frame_buf = buf;
    d->capacity = cap;
    d->frame_len = 0;
    d->stream_offset = 0;
    d->frame_start = 0;
    d->error_offset = 0;
    d->state = ST_NORMAL;
    d->frame_ready = 0;
}

void esc_decoder_reset(esc_decoder_t *d) {
    d->frame_len = 0;
    d->stream_offset = 0;
    d->frame_start = 0;
    d->error_offset = 0;
    d->state = ST_NORMAL;
    d->frame_ready = 0;
}

static esc_status_t append_byte(esc_decoder_t *d, uint8_t b,
                                uint64_t offset) {
    if (d->frame_len >= d->capacity) {
        d->error_offset = offset;
        return ESC_FRAME_TOO_LARGE;
    }
    d->frame_buf[d->frame_len++] = b;
    return ESC_OK;
}

esc_status_t esc_decoder_feed(esc_decoder_t *d,
                              const uint8_t *in, size_t in_len) {
    if (in_len == 0) {
        return d->frame_ready ? ESC_FRAME : ESC_NEED_MORE;
    }
    if (d->frame_ready) {
        d->frame_ready = 0;
        d->frame_len = 0;
    }
    for (size_t i = 0; i < in_len; ++i) {
        uint8_t b = in[i];
        uint64_t offset = d->stream_offset++;

        if (d->state == ST_ESCAPED) {
            d->state = ST_NORMAL;
            if (b == ESC_BYTE) {
                esc_status_t s = append_byte(d, ESC_BYTE, offset);
                if (s != ESC_OK) return s;
            } else if (b == ESC_N) {
                esc_status_t s = append_byte(d, TERM_BYTE, offset);
                if (s != ESC_OK) return s;
            } else {
                /* 非法转义：定位到引入错误的反斜杠 */
                d->error_offset = offset - 1;
                return ESC_BAD_ESCAPE;
            }
        } else if (b == ESC_BYTE) {
            d->state = ST_ESCAPED;
        } else if (b == TERM_BYTE) {
            d->frame_start = d->stream_offset; /* 下一帧起始偏移 */
            d->frame_ready = 1;
            return ESC_FRAME;
        } else {
            esc_status_t s = append_byte(d, b, offset);
            if (s != ESC_OK) return s;
        }
    }
    return ESC_NEED_MORE;
}

esc_status_t esc_decoder_finish(esc_decoder_t *d) {
    if (d->state == ST_ESCAPED) {
        d->error_offset = d->stream_offset - 1;
        return ESC_TRUNCATED_ESCAPE;
    }
    if (d->frame_ready) {
        return ESC_OK; /* 最后一个交付帧恰好是流结尾，无残留帧 */
    }
    if (d->frame_len > 0) {
        d->error_offset = d->frame_start;
        return ESC_MISSING_TERMINATOR;
    }
    return ESC_OK;
}

size_t esc_encoded_len(const uint8_t *payload, size_t payload_len) {
    size_t total = 1; /* 终止符 */
    for (size_t i = 0; i < payload_len; ++i) {
        uint8_t b = payload[i];
        total += (b == ESC_BYTE || b == TERM_BYTE) ? 2 : 1;
    }
    return total;
}

size_t esc_frame_encode(uint8_t *out, size_t out_cap,
                        const uint8_t *payload, size_t payload_len) {
    size_t need = esc_encoded_len(payload, payload_len);
    if (need > out_cap) {
        return (size_t)-1;
    }
    size_t off = 0;
    for (size_t i = 0; i < payload_len; ++i) {
        uint8_t b = payload[i];
        if (b == ESC_BYTE) {
            out[off++] = ESC_BYTE;
            out[off++] = ESC_BYTE;
        } else if (b == TERM_BYTE) {
            out[off++] = ESC_BYTE;
            out[off++] = ESC_N;
        } else {
            out[off++] = b;
        }
    }
    out[off++] = TERM_BYTE;
    return off;
}

const char *esc_status_str(esc_status_t s) {
    switch (s) {
    case ESC_OK: return "OK";
    case ESC_NEED_MORE: return "NEED_MORE";
    case ESC_FRAME: return "FRAME";
    case ESC_BAD_ESCAPE: return "BAD_ESCAPE";
    case ESC_TRUNCATED_ESCAPE: return "TRUNCATED_ESCAPE";
    case ESC_MISSING_TERMINATOR: return "MISSING_TERMINATOR";
    case ESC_FRAME_TOO_LARGE: return "FRAME_TOO_LARGE";
    default: return "UNKNOWN";
    }
}
