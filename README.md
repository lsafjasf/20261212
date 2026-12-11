# 事件订阅登记表在线迁移

零第三方依赖的 Go 可执行协议模型：把事件订阅登记表从旧协调集群在线迁移到新
协调集群，保证订阅新增/撤销在整个切换过程中**只生效一次**，零重复投递、零漏
订阅，切换不超过 10 秒，百万订阅 20 分钟内迁完，同步吞吐允许降到基线 60%，
进程内存不超过 512 MiB。

## 验收

```bash
go run ./cmd/migbench -json artifacts/demo-result.json
```

压测程序对任一硬指标不达标都会以非零退出码结束，并把 15 项机器可判定门禁写入
JSON 报告。最近一次本机（Linux、Go 1.27.4、20 逻辑核）结果：

| 验收项 | 目标 | 实测 |
| --- | ---: | ---: |
| 规模行数 | 1,000,000 行精确复制 | dst 1,000,000，校验和一致，修复 0 行 |
| 切换发布 | 单次原子发布 | `published=true`，约 176 ms（预算 10 s） |
| 混沌切换 | ≤ 10 s | 约 2 ms |
| 提交失败 | 0 | 瞬时故障全部重试成功，failed=0 |
| 操作幂等 | 每个 OpID 恰好一次 | 双集群重复被 OpID 索引折叠 |
| 终态对账 | 与 oracle 一致 | 校验和、计数完全相等，无需修复 |
| 投递 | 零漏投零重复 | intents 去重后 accepted 精确，dispatch 错误 0 |
| 迁移耗时 | ≤ 1200 s | 百万行约 0.8 s（容量模型 60% 限流仍远低于预算） |
| 进程内存 | ≤ 512 MiB | VmHWM 约 389 MiB |

## 需求到实现

| 需求 | 实现位置 | 保证方式 |
| --- | --- | --- |
| 操作只生效一次 | `internal/registry/cluster.go` | Append/Replay 以 OpID 为主键去重，重试与跨集群重复返回同一 LSN |
| 旧写不覆盖新写 | `Cluster.applyLocked`、`ApplyReplay` | revision 单调，stale revision 拒绝并计入跳过统计 |
| 切换原子、单方向 | `internal/registry/router.go` | 原子 endpoint + epoch，writer 每次尝试重读路由 |
| 迁移一致性点 | `Migrator.Snapshot` | 记录 boundary LSN，并行分块快照，之后变更只走日志回放 |
| 不丢增量 | `Migrator.Drain`、`Cutover` | fence 旧集群后 final drain 到 terminal LSN，读故障重试 |
| 10 秒切换 | `Migrator.Cutover` | 临界区只做 fence、final drain、校验、发布；无 sleep、无批量 RTT 模拟 |
| 零漏订阅/零多余 | `Migrator.Reconcile` | 分块双向对账，缺失/内容差异可修复，发布前后校验和必须相等 |
| 零重复投递 | `internal/registry/delivery.go` | `(eventID, subID)` 去重表，瞬时故障重试与重路由副本全部抑制 |
| oracle 独立判定 | `internal/registry/oracle.go` | 单线程参考模型重放同一逻辑操作流，终态校验和必须等于目标集群 |
| 60% 吞吐/20 分钟 | `internal/registry/capacity.go` | 解析容量模型：有效吞吐=基线×0.6，投影耗时对比 1200 s 预算 |
| 512 MiB 内存 | `cmd/migbench/main.go`、`memory.go` | `debug.SetMemoryLimit` 软上限 + 紧凑 Row 结构 + 50 ms RSS 采样/VmHWM |

## 目录

- `internal/registry`：集群、幂等日志、路由、迁移器、对账、投递、oracle、容量模型。
- `cmd/migbench`：规模场景、混沌场景、内存采样、门禁与 JSON 报告。
- `artifacts/demo-result.json`：最近一次压测的机器判定报告。

## 验证命令

```bash
make verify     # gofmt + vet + race 测试 + 全量压测
go test ./...   # 单元测试（幂等、stale revision、并发迁移、修复、投递去重）
```
