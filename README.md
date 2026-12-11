# 20261212

时序数据保留层从热存储切换到新集群的迁移方案与可运行参考实现。

## 快速开始

```bash
python3 -m unittest discover -s tests -v   # 15 个单元测试
python3 -m sim.run_migration               # 端到端 SLO 仿真
python3 -m sim.scenarios                   # 基线/故障/回滚三场景
```

## 目录

- `docs/design.md`：完整设计（单权威、零缺口零重复、8 s 切换、
  p99 ≤ 120 ms、压缩延后 5 min、内存 ≤ 256 MiB 的达标论证）
- `retention_migration/`：分片、清单、复制、压缩、路由、切换协调器
- `sim/`：确定性仿真与 SLO 断言
- `tests/`：单元测试
