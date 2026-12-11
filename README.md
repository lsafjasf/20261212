# 容器卷双编排存储逐步迁移参考实现

面向“两套编排存储之间迁移容器卷挂载目录”的硬约束，提供可运行的 Python
标准库参考实现、确定性万卷 SLO 仿真、真实文件系统校验和单元测试。

## 验收指标

| 指标 | 目标 | 当前验证结果 |
| --- | --- | --- |
| 错误挂载 | 0 | 快照单平面构造校验 + 10k 真实目录审计 0 不一致 |
| 双重写 | 0 | 单代际单平面发布；栅栏后旧面写请求全部拒绝 |
| 单次域切换 | ≤ 9 s | 100 个域模型最大 1.318 s，保守最坏规划 2.373 s |
| 万卷迁移 | ≤ 480 s | 24 worker 确定性仿真 250.697 s；最坏任务界 375.3 s |
| 挂载查询 p99 | ≤ 80 ms | 100k 内存点查 p99 ≈ 0.0021 ms；HTTP 回环 2k 次 p99 = 0.584 ms |
| 临时元数据 | ≤ 128 MiB | 实测 3.804 MiB |

完整机器可读报告：`artifacts/volume-migration-report.json`。

## 快速开始

```bash
make test      # 13 个单元/集成测试
make sim       # 确定性万卷仿真（不创建 10k 真实目录）
make verify    # 确定性仿真 + 真实 10k 目录拷贝/切换/审计
```

也可以直接运行：

```bash
python3 -m unittest discover -s tests -v
python3 -m sim.run_migration --skip-real-fs
python3 -m sim.run_migration
```

## 目录

- `docs/design.md`：生产架构、状态机、9 秒预算、零错挂/零双写论证与运维回滚。
- `volume_migration/model.py`：不可变卷规格、映射和单平面 `MappingSnapshot`。
- `volume_migration/catalog.py`：原子代际目录、CAS 发布、查询基准。
- `volume_migration/storage.py`：校验拷贝、私有暂存、同文件系统原子发布。
- `volume_migration/coordinator.py`：栅栏、尾同步、CAS 翻转、重载与预算控制。
- `volume_migration/fence.py`：写栅栏状态机和节点陈旧代际拒绝。
- `volume_migration/scheduler.py`：有界 worker 万卷调度与最坏时间界。
- `volume_migration/metadata.py`：128 MiB 临时元数据台账。
- `volume_migration/query_server.py` / `http_benchmark.py`：HTTP 查询端点与基准。
- `sim/`：万卷确定性仿真和真实文件系统规模验证。
- `tests/`：不变量、CAS、文件系统切换、故障补偿、HTTP 和规模 SLO 测试。

## 生产落地说明

参考实现验证控制面不变量与容量模型；接入真实环境时，需把
`WriteGate` 替换为编排存储/文件系统的写栅栏或只读租约，把
`NodeReloadApplier` 替换为容器运行时/节点 agent 的真实挂载重载事务，
并用真实 `rsync`/存储带宽直方图替换 `copy_duration_ms` 模型。
