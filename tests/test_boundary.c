#include "../src/escframe.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/*
 * 错误边界定位准确率核验：对同一畸形流，比较“一次性整段解码”
 * 与“每个可能块大小解码”的终态状态码与 error_offset。
 * 任意缓冲边界下分类与定位必须逐位一致。
 */

static int failures = 0;
static long total_cases = 0;

static void compare_chunkings(const uint8_t *in, size_t len) {
    uint8_t buf[512];

    /* 参考路径：整段一次性喂入，但驱动到流末尾得到最终终态 */
    esc_decoder_t whole;
    esc_decoder_init(&whole, buf, sizeof(buf));
    esc_status_t ref = ESC_NEED_MORE;
    size_t wpos = 0;
    while (wpos < len) {
        uint64_t before = whole.stream_offset;
        ref = esc_decoder_feed(&whole, in + wpos, len - wpos);
        wpos += (size_t)(whole.stream_offset - before);
        if (ref != ESC_FRAME && ref != ESC_NEED_MORE) break;
    }
    if (ref == ESC_NEED_MORE || ref == ESC_FRAME)
        ref = esc_decoder_finish(&whole);
    uint64_t ref_off = whole.error_offset;

    for (size_t chunk = 1; chunk <= len; ++chunk) {
        esc_decoder_t d;
        esc_decoder_init(&d, buf, sizeof(buf));
        esc_status_t st = ESC_NEED_MORE;
        size_t pos = 0;
        while (pos < len) {
            size_t n = len - pos;
            if (n > chunk) n = chunk;
            uint64_t before = d.stream_offset;
            st = esc_decoder_feed(&d, in + pos, n);
            pos += (size_t)(d.stream_offset - before);
            if (st != ESC_FRAME && st != ESC_NEED_MORE) break;
        }
        if (st == ESC_NEED_MORE || st == ESC_FRAME)
            st = esc_decoder_finish(&d);

        ++total_cases;
        if (st != ref || d.error_offset != ref_off) {
            ++failures;
            printf("  FAIL len=%zu chunk=%zu ref=%s@%llu got=%s@%llu\n",
                   len, chunk, esc_status_str(ref),
                   (unsigned long long)ref_off,
                   esc_status_str(st),
                   (unsigned long long)d.error_offset);
        }
    }
}

int main(void) {
    srand(20261212u);
    const uint8_t alphabet[] = {
        'a', 'b', ESC_BYTE, TERM_BYTE, ESC_N, 'z', 0x00, 0xFF
    };

    /* 1) 随机流（含大量畸形转义与缺失终止） */
    for (int iter = 0; iter < 4000; ++iter) {
        uint8_t in[40];
        size_t len = (size_t)(1 + rand() % sizeof(in));
        for (size_t i = 0; i < len; ++i) {
            in[i] = alphabet[rand() % (sizeof(alphabet))];
        }
        compare_chunkings(in, len);
    }

    /* 2) 针对性畸形模式 */
    uint8_t patterns[][8] = {
        {ESC_BYTE},
        {ESC_BYTE, ESC_BYTE, ESC_BYTE},
        {'a', ESC_BYTE, TERM_BYTE},
        {ESC_BYTE, 'q', TERM_BYTE},
        {'a', TERM_BYTE, 'b', ESC_BYTE},
        {TERM_BYTE, ESC_BYTE, ESC_N, ESC_BYTE},
        {ESC_BYTE, ESC_BYTE, TERM_BYTE, 'x'}
    };
    size_t plens[] = {1, 3, 3, 3, 4, 4, 4};
    for (size_t i = 0; i < sizeof(plens) / sizeof(plens[0]); ++i) {
        compare_chunkings(patterns[i], plens[i]);
    }

    printf("boundary cases=%ld failures=%d\n", total_cases, failures);
    return failures ? 1 : 0;
}
