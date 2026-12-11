# Patchgate

运行中服务的补丁验收网关。生产请求始终由当前完整版本处理；候选版本通过有界、异步影子流量验收，满足业务错误率、延迟和 CPU 预算后才允许晋级，撤回只做一次原子快照切换。

## 保障对应关系

| 要求 | 实现 |
| --- | --- |
| 不停止流量判断新实现 | 生产请求同步走当前版本，候选实现异步接收采样的影子请求 |
| 每个请求只看到一个完整版本 | 请求开头只加载一次 `atomic.Pointer[Snapshot]`，版本切换替换整个不可变快照 |
| 业务错误率低于 0.05% | 候选 5xx、显式 `X-Business-Error`、panic、响应语义不一致均计为失败；严格使用 `< 0.0005` |
| 撤回不超过 2 秒 | 原子替换快照，不等待在途请求；实测切换为微秒级，并在状态中报告 `last_rollback_ms` |
| CPU 额外不超过 15% | 按“进程 CPU 秒 / 生产请求数”校准和比较，避免流量变化污染指标 |
| 主路径 p99 上升不超过 8% | 同一验收窗口内；候选处理器 p99 对比稳定处理器 p99，排除跨时间流量差异 |
| 不得拒绝健康请求 | 影子队列满时只丢影子样本，不阻塞、不降级、不对生产请求做负载拒绝 |

非采样生产请求不会被额外 `ResponseWriter` 包装；默认只对 2% 的请求复制影子输入和输出。p99 门禁对亚毫秒基线设置了 1ms 的测量噪声下限，避免几微秒的调度抖动被放大成百分比误判。

## 架构

- `internal/gate/switcher.go`：不可变 `Version` 快照与单调递增 generation，原子切换。
- `internal/gate/manager.go`：验收状态机、CPU/p99 基线与门禁决策。
- `internal/gate/handler.go`：生产请求单快照执行，采样请求生成影子任务。
- `internal/gate/shadow.go`：有界队列和影子执行、业务错误/响应差异统计。
- `internal/service/service.go`：业务与运维 HTTP API。
- `internal/versions/pricing.go`：稳定版和候选版共用的定价契约，可注入故障。
- `cmd/loadgen`：HTTP 压测和 p99/状态/版本分布输出。

验收流程：

```text
accept -> calibrating (可选) -> accepting -> ready -> promote
                                          \-> failed
任意阶段 -> rollback -> stable snapshot
```

如果启动验收时还没有足够的 CPU/p99 基线，生产流量继续正常服务，但不立即发送影子请求；系统先采集生产基线，再自动开始影子采样。

## 运行

要求 Go 1.26+，Linux（CPU 采样使用 `getrusage`）。

```bash
make build
./bin/patchgate -addr :8080
```

默认稳定版为 `v1`，候选版为 `v2`，影子采样率 2%，晋级前至少 500 个候选样本。

管理 API：

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/healthz` | 存活检查 |
| `GET` | `/admin/patch/status` | 验收状态、门禁指标和最近撤回耗时 |
| `POST` | `/admin/patch/accept` | 开始候选影子验收 |
| `POST` | `/admin/patch/promote` | 仅在 `phase=ready` 时晋级 |
| `POST` | `/admin/patch/rollback` | 立即恢复撤回目标快照 |

业务测试接口：

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/pricing \
  -H 'Content-Type: application/json' \
  -d '{"sku":"basic","quantity":2,"coupon":"SAVE10"}'
```

可选参数：`-sample`、`-min-samples`、`-error-budget`、`-p99-budget`、`-cpu-budget`、`-max-acceptance`、`-admin-token`。故障注入参数 `-candidate-fail-every`、`-candidate-mismatch-every`、`-candidate-delay` 用于演示门禁拒绝和队列隔离。

## 验收演示

```bash
curl -sS -X POST http://127.0.0.1:8080/admin/patch/accept
./bin/loadgen -url http://127.0.0.1:8080/v1/pricing -duration 8s -concurrency 8
curl -sS http://127.0.0.1:8080/admin/patch/status
curl -sS -X POST http://127.0.0.1:8080/admin/patch/promote
./bin/loadgen -url http://127.0.0.1:8080/v1/pricing -duration 3s -concurrency 8
curl -sS -X POST http://127.0.0.1:8080/admin/patch/rollback
```

`make smoke` 会自动完成上述验收、晋级、全量 v2、撤回、全量 v1 和健康状态检查。

## 门禁指标

- `error_rate`：候选失败请求 / 候选样本。响应内容与稳定版不一致也视为失败，因为该请求不满足生产契约。
- `stable_p99_ms`：验收窗口内稳定版生产处理时延 p99。
- `candidate_p99_ms`：候选处理器执行时延 p99。
- `cpu_overhead`：`(候选期每生产请求 CPU - 稳定基线每生产请求 CPU) / 稳定基线`。
- `rollback_within_sla`：最近一次撤回是否在 2 秒内完成。
- `dropped_samples`：影子队列满时丢弃的样本数；该值上升不会影响生产成功率。

只有以下条件同时成立才会进入 `ready`：

1. 候选样本数达到 `-min-samples`；
2. `error_rate < 0.0005`；
3. 候选 p99 不超过同一窗口稳定 p99 的 1.08 倍（不足 1ms 时按 1ms 噪声下限）；
4. CPU 额外开销不超过 15%；
5. CPU 开销已成功测量，且在 `-max-acceptance` 内完成判定。

## 验证

```bash
make test
make race
make vet
make smoke
```

测试覆盖阈值边界、原子快照不混版本、候选错误拒绝、晋级/撤回、影子队列不阻塞生产、健康请求始终成功，以及管理 API 鉴权和生命周期。

最近一次完整验收记录见 `artifacts/verification.md`。
