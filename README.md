# 事件驱动优先级继承服务

该服务在运行中切换优先级继承范围，解决低优先后台任务长期持锁、把高优先请求压在锁后的调度倒置问题。调度状态由一个事件循环串行维护，工作线程最多 2 个，CPU 并行度硬限制为 2 核。

## 核心语义

- `off`：关闭继承，锁持有者保持原优先级。
- `background`：只把低优先锁持有者提升到最高等待者的优先级。
- `all`：任意优先级的锁持有者都可被等待者提升。
- `Lock` 在步骤开始时获取；不写 `Release` 时锁会跨步骤保留，直到某一步设置 `Release: true`。
- 每一步都是一个调度边界。继承用于缩短持锁者被普通任务插队的等待，单步自身的工作时长仍应保持有界。
- 低优先任务等待达到截止窗口的 80% 后进入内部截止优先队列，保证在 7 秒默认窗口内获得执行。
- `GOMAXPROCS` 和 worker 数均不超过 2。步骤是事件驱动的有界工作单元，空闲 worker 不占用 CPU。

## 一致性保证

- 单个事件循环独占任务、就绪队列和锁所有权状态，不存在跨 goroutine 的锁状态写入。
- 每个 job ID 只允许提交一次；重复提交返回 `ErrDuplicateJob`，不会再次入队。
- 每次 worker 执行都带有 `step + run token`。过期或重复完成事件只计入 `duplicate_executions`，不会推进任务状态。
- 锁释放必须由当前 owner 发起；否则计入 `lock_ownership_errors` 并使任务失败。
- 范围切换只刷新调度优先级，不修改任务执行位置、锁 owner 或完成状态。

## 运行服务

```bash
go run ./cmd/piservice -addr :8080 -low-deadline 7s
```

运行中切换继承范围：

```bash
curl -X PUT http://localhost:8080/v1/inheritance \
  -H 'Content-Type: application/json' \
  -d '{"scope":"background"}'
```

提交一个后台持锁任务：

```bash
curl -X POST http://localhost:8080/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "id":"background-scan",
    "priority":"low",
    "steps":[
      {"name":"acquire","lock":"orders","work_ms":2},
      {"name":"scan-1","work_ms":2},
      {"name":"scan-2","work_ms":2},
      {"name":"release","release":true,"work_ms":1}
    ]
  }'
```

读取运行指标：

```bash
curl http://localhost:8080/v1/metrics
```

`/v1/metrics` 返回 `high_priority_p99_ms`、`duplicate_executions`、`lock_ownership_errors`、`locks`、`workers` 和 CPU 并行度上限。`/v1/config` 返回当前继承范围及 7 秒低优先截止窗口。

## 验收

完整 soak 会并发执行：

- 1000 次继承激活和 1000 次撤销；
- 1000 个高优先持锁请求；
- 两个持续占用 worker 的普通任务；
- 一个被持续压后的低优先任务；
- 每 20 ms 一次进程 CPU 采样。

```bash
go run ./cmd/acceptance
```

本机一轮结果：

```json
{
  "scope_activations": 1000,
  "scope_revocations": 1000,
  "high_requests": 1000,
  "duplicate_executions": 0,
  "lock_ownership_errors": 0,
  "high_priority_p99_ms": 5.460565,
  "low_priority_delay_ms": 5605.165169,
  "low_priority_deadline_ms": 7000,
  "cpu_cores_peak": 0.07829151240652565,
  "cpu_parallelism_limit": 2,
  "pass": true
}
```

常规验证：

```bash
go test ./...
go test -race ./...
go vet ./...
```

单元测试还覆盖继承开/关的对照场景：关闭继承时高优先请求被普通任务明显压后，开启 `background` 后同一场景延迟回落到 95 ms 内。
