#ifndef RBPTGEN_H
#define RBPTGEN_H

#include <stdint.h>
#include <stddef.h>

/* 注入坏项的描述（索引基于条目序号，从 0 开始） */
typedef struct {
    uint64_t *bad_page_idx;   /* 失效页号注入点 */
    size_t    bad_page_cnt;
    uint64_t *mutex_groups;   /* 注入互斥冲突的组号 */
    size_t    mutex_cnt;
    int       trunc_tail;     /* 非 0：尾部追加不完整字节 */
    uint64_t  trunc_declared; /* 头部虚增的声明条目数 */
} rbpt_corrupt_plan;

/* 生成器配置 */
typedef struct {
    uint64_t seed;
    uint32_t page_count;
    uint64_t entry_count;
    const rbpt_corrupt_plan *corrupt; /* NULL = 健康表 */
} rbpt_gen_cfg;

/* 确定性 PRNG（splitmix64） */
uint64_t rbpt_next_u64(uint64_t *state);

/* 生成第 idx 个健康条目（16 字节，写入 out）。 */
void rbpt_gen_entry(const rbpt_gen_cfg *cfg, uint64_t idx, uint8_t out[16]);

/* 流式写出整张表到文件。返回 0 成功。 */
int rbpt_gen_file(const char *path, const rbpt_gen_cfg *cfg);

#endif
