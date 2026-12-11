#ifndef RBPT_H
#define RBPT_H

#include <stdint.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

#define RBPT_MAGIC        0x54504252u /* "RBPT" little-endian */
#define RBPT_VERSION      1u
#define RBPT_HEADER_SIZE  32u
#define RBPT_ENTRY_SIZE   16u
#define RBPT_MUTEX_GROUPS 65536u

/* 坏项分类 */
typedef enum {
    RBPT_BAD_PAGE  = 1, /* 失效页号：page_no >= page_count，单条隔离 */
    RBPT_BAD_MUTEX = 2, /* 互斥冲突：同组不同 action，整组隔离 */
    RBPT_BAD_TRUNC = 3  /* 截断尾项：尾部不足完整条目/实际少于声明 */
} rbpt_bad_kind;

typedef struct {
    uint32_t magic;
    uint16_t version;
    uint16_t flags;
    uint32_t page_count;
    uint32_t entry_count;
    uint32_t header_crc; /* 前 16 字节 CRC32 */
    uint8_t  reserved[12];
} rbpt_header_t;

typedef struct {
    uint32_t page_no;
    uint8_t  action;
    uint16_t mutex_id;
    uint8_t  flags;
    uint32_t param;
    uint32_t reserved;
} rbpt_entry_t;

typedef void (*rbpt_on_entry_fn)(const rbpt_entry_t *entry,
                                 uint64_t index, void *user);
typedef void (*rbpt_on_bad_fn)(rbpt_bad_kind kind, uint64_t index,
                               uint64_t offset, uint32_t detail,
                               void *user);

typedef struct {
    uint64_t entries_total;
    uint64_t entries_good;
    uint64_t bad_page;
    uint64_t bad_mutex;
    uint64_t bad_trunc;
    uint64_t declared_count;
    uint32_t page_count;
} rbpt_stats_t;

/*
 * 流式两遍扫描器（常驻内存 O(1)，约 128 KiB 互斥表）：
 *   1) rbpt_scanner_model() 按序喂入全部条目（可分块），仅建模不下发；
 *   2) rbpt_scanner_emit()  按同样顺序再喂一遍，下发健康条目并定位坏项。
 * 互斥冲突组在建模完成后才确定，因此冲突组条目零下发（零误导）。
 * 每次喂入的字节数必须是 RBPT_ENTRY_SIZE 的整数倍。
 */
typedef struct rbpt_scanner rbpt_scanner_t;

rbpt_scanner_t *rbpt_scanner_new(uint32_t page_count);
void rbpt_scanner_free(rbpt_scanner_t *s);
int rbpt_scanner_model(rbpt_scanner_t *s, const void *entries, size_t bytes);
int rbpt_scanner_emit(rbpt_scanner_t *s, const void *entries, size_t bytes,
                      rbpt_on_entry_fn on_entry, rbpt_on_bad_fn on_bad,
                      void *user, rbpt_stats_t *stats);

/* 一次性解析内存中的整张表（内部即两遍扫描）。 */
int rbpt_parse_buffer(const void *buf, size_t len,
                      rbpt_on_entry_fn on_entry,
                      rbpt_on_bad_fn on_bad,
                      void *user,
                      rbpt_stats_t *stats);

/* 分块流式解析文件，常驻内存 O(1)。 */
int rbpt_parse_file(const char *path,
                    rbpt_on_entry_fn on_entry,
                    rbpt_on_bad_fn on_bad,
                    void *user,
                    rbpt_stats_t *stats);

uint32_t rbpt_crc32(const void *data, size_t len);

#ifdef __cplusplus
}
#endif
#endif
