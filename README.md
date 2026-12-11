# 20261212

## 流式分区所有权目录在线迁移

本仓库交付“流式分区所有权目录从旧协调集群在线迁移到新协调集群”的技术设计与确定性参考仿真。

### 交付物

- [`docs/stream-partition-ownership-migration-design.md`](docs/stream-partition-ownership-migration-design.md)：完整技术设计，覆盖单写者协议、9 秒切换预算、百万分区 12 分钟调度、心跳 p99 ≤ 120 ms、迁移带宽 ≤ 基线 55%、对账、回滚与验收。
- [`sim/ownership_migration.py`](sim/ownership_migration.py)：纯 Python 标准库仿真，校验调度、fence、心跳延迟和带宽账本。
- [`tests/test_ownership_migration.py`](tests/test_ownership_migration.py)：状态机、调度、带宽和端到端 SLO 测试。

### 验证命令

```bash
python3 -m py_compile sim/ownership_migration.py tests/test_ownership_migration.py
python3 -m unittest discover -s tests -v
python3 -m sim.ownership_migration
python3 -m sim.ownership_migration --json
```

默认仿真规模为 1,000,000 个分区、每批 256 个、64 个并发 lane；当前结果为最坏规划 648 s、切换最大 5.666 s、心跳 p99 91.83 ms、带宽比 0.492，8 个测试全部通过。
