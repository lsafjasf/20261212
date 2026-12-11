# 20261212

# 功能开关状态在线迁移

本仓库给出一套满足“整包一致、零状态差异、零错代读取、5 秒收敛、错误率
<0.05%”目标的在线存储迁移协议，并用 Python 标准库实现可执行参考模型。

## 文档

- [`DESIGN.md`](DESIGN.md)：协议、正确性证明、SLO 预算、生产映射与回滚。
- [`flag_migration/`](flag_migration/)：版本化开关快照、CDC、代际路由、
  栅栏切换和请求客户端。
- [`tests/test_migration.py`](tests/test_migration.py)：一致性、并发、栅栏
  重试和失败回滚测试。
- [`benchmark_migration.py`](benchmark_migration.py)：并发验收负载与
  JSON 指标输出。

## 运行

```bash
python3 -m unittest discover -s tests -v
python3 benchmark_migration.py
python3 benchmark_migration.py --flags 2000 --readers 16 --writers 8 \
  --post-cutover-seconds 2 --output artifacts/migration-benchmark-large.json
```

基准默认写入 `artifacts/migration-benchmark.json`，所有阈值通过时退出码为 0。
