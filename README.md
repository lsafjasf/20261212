# 在线时钟服务

这是一个可运行时切换唤醒档位的在线时钟调度器。交互任务使用高精度通道，
后台批量任务使用可合并的粗粒度通道；两条通道共享同一个事件循环和定时器。

## 目标

- 高精度任务超时遗漏为 0，截止误差不超过 20 ms。
- 粗粒度模式下低优先级任务最多延后 800 ms。
- 批量任务吞吐不低于逐任务定时器基线的 80%。
- 每 10 万次唤醒的进程 CPU 时间至少下降 25%。
- 无需重启即可在 `coarse` 和 `precise` 之间切换。

## 运行

```bash
go test ./...
go test -race ./...
go run ./cmd/clockd -addr :8080
```

默认配置为 `coarse` 模式：交互任务量化到 2 ms，批量任务量化到 800 ms 窗口，
并预留 20 ms 抖动余量，因此实际批量延后不会超过 800 ms。

运行验收基准：

```bash
go run ./cmd/clockbench -n 100000 -rounds 5 -enforce
```

基准将 10 万次唤醒的逐任务 `time.AfterFunc` 实现作为基线，与共享定时器实现
比较。吞吐按输入已可调度后的首个到末个回调窗口计算，避免把粗粒度模式允许的
等待时间误算为吞吐下降。本机一次示例结果：

```text
throughput ratio:    1.189 (1673940 vs 1408209 wakeups/s)
CPU reduction:       58.6% (114.834 ms vs 277.581 ms per 100k)
interactive misses:  0
max interactive err: 2.855 ms
max batch delay:     410.272 ms
acceptance:          PASS
```

性能数字取决于机器负载；请以目标机器的 `-enforce` 结果为准。

## 为什么能同时满足精度和 CPU 目标

调度器维护两个最小堆：

- `high`：交互任务；在 `precise` 模式下也包含所有批量任务。
- `batch`：`coarse` 模式下的后台任务。

每轮先处理已经到期的 `high` 任务，再处理 `batch`。批量回调按 750 µs
时间片执行，每个时间片后重新检查命令通道和实时堆，因此大批量回调不会长期
阻塞临近截止的交互任务。批量提交按 512 条分块插入，并在插入过程中检查高精度
堆；单个超大批次也不会吞掉全部事件循环时间。

所有任务最终落到同一个 `time.Timer` 上。到期时间相同的任务一次唤醒即可全部
分配，减少定时器重排和无效唤醒。

## HTTP 接口

### 切换档位

```bash
curl -X PUT localhost:8080/v1/mode \
  -H 'content-type: application/json' \
  -d '{"mode":"precise"}'
```

### 提交一个唤醒并等待结果

```bash
curl -X POST localhost:8080/v1/wakeups \
  -H 'content-type: application/json' \
  -d '{
    "deadline": "2026-12-12T12:00:00.020Z",
    "priority": "interactive",
    "wait": true
  }'
```

返回示例：

```json
{
  "id": 42,
  "deadline": "2026-12-12T12:00:00.02Z",
  "priority": "interactive",
  "mode": "coarse",
  "dispatched": "2026-12-12T12:00:00.021Z",
  "lateness_ms": 1.0,
  "missed": false
}
```

`wait=false` 时返回 `202 Accepted`。批量提交：

```bash
curl -X POST localhost:8080/v1/wakeups/batch \
  -H 'content-type: application/json' \
  -d '{"wakeups":[
    {"deadline_unix_ms":1765533600020,"priority":"batch"},
    {"deadline":"2026-12-12T12:00:00.020Z","priority":"interactive"}
  ]}'
```

### 指标

```bash
curl localhost:8080/v1/stats
```

关键字段：

- `interactive_missed`：超过 20 ms 交互预算的次数，目标为 0。
- `max_interactive_lateness_ns`：最大交互截止误差。
- `max_batch_lateness_ns`：最大批量延后。
- `timer_wakeups`：实际定时器唤醒次数。
- `mode_switches`：运行时档位切换次数。
- `callback_panics`：被隔离的回调 panic 次数。

## 库接口

```go
s, err := clock.New(clock.DefaultConfig())
if err != nil {
    log.Fatal(err)
}
defer s.Close()

id, err := s.Schedule(clock.Request{
    Deadline: time.Now().Add(10 * time.Millisecond),
    Priority: clock.PriorityInteractive,
    Callback: func(event clock.Event) {
        // 必须快速返回，不能同步调用 Schedule/Stats/Close。
    },
})

err = s.SetMode(clock.ModePrecise)
stats := s.Stats()
```

批量生产者应使用 `ScheduleMany`，避免每条任务一次控制面往返。

## 约束

- 回调在调度事件循环内执行。回调阻塞会推迟其他任务；耗时工作应投递到业务
  worker。
- 回调内不能同步调用会等待事件循环的方法，否则会死锁。
- 用户态实现无法提供硬实时保证；SLO 依赖 Go runtime 和操作系统按时调度。
  指标会如实记录实际遗漏和最大误差。
- `Close` 不冲刷未到期任务，适合进程退出时快速停止。
