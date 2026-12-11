# 工作流运行目录代际迁移

将工作流运行目录从旧协调存储在线迁移到新协调存储的参考实现与设计文档。

## 交付物

- `docs/DESIGN.md`：完整设计，含不变量论证、12 秒切换预算分解、故障回滚。
- `workflow_migration/`：代际路由、存储原语、worker、迁移编排器。
- `tests/`：8 个单元/并发测试，覆盖栅栏重试、崩溃恢复、并发去重、
  处理中实例切换。
- `benchmark_migration.py`：5 万实例端到端基准，输出机器可读 SLO 报告。
- `scripts/verify.sh`：一键复现全部验收。

## 运行

```bash
python3 -m unittest discover -s tests -v
python3 benchmark_migration.py --runs 50000 --json artifacts/benchmark.json
```

## 设计要点

- 代际以运行实例为单位 pin，业务读取只能命中一个存储，混代读取为零。
- 切换只发生在已完成步骤边界：先排水租约、校验副本，再装栅栏、repin。
- 副作用以 `run_id#stepN` 幂等键先占后执行，崩溃恢复只补提交。
- 回填与 CDC 在切换前完成，切换窗口只剩排水、fence 与路由发布。
