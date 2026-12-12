# Stack Budget Service

一个可运行中的栈预算重排服务，用于十万级在途请求。每类请求在执行前取得固定字节的栈租约，预算缩容只回收空闲份额；活动请求的栈租约在显式释放前不会被抢占。

## 验收结果

`artifacts/benchmark.json` 由 `make bench` 生成：

| 指标 | 结果 |
| --- | --- |
| 在途请求 | 100,000，4096 条 Unix 长连接流水线 |
| 成功率 | 100.0000%（100,000 / 100,000） |
| 端到端 p99 | 87.936 ms |
| 服务端执行 p99 | 32.567 ms |
| 峰值 goroutine 栈内存 | 17.1 MiB |
| 进程峰值 RSS | 39.4 MiB |
| 栈预算 | 512 MiB |

基准只测协议、预算获取、栈探测与响应路径，不注入额外业务睡眠；这样 p99 反映并发基础设施开销，而不是任意业务工作量。本机 20 CPU，服务端 `GOMAXPROCS=14`，压测器 `GOMAXPROCS=6`，避免二者争抢同一批核导致抖动。

## 设计

### 栈类与租约

活动请求按栈类获取租约：

| 类 | 单请求预算 | 默认份额 |
| --- | ---: | ---: |
| `compact` | 3 KiB | 72% |
| `standard` | 8 KiB | 20% |
| `deep` | 24 KiB | 8% |

租约字节从取得时开始占用，直到请求执行结束调用 `Release`。低优先级请求可以排队，但排队请求不持有栈；活动租约不会因配额变化而失效。

### 运行中重排

`budget.Manager.Rebalance` 先在总预算内重算目标分区，再处理活动用量：

- 目标小于活动用量的类只把配额降到活动用量，不回收活动栈。
- 缩容类的空闲配额按目标缺口转给扩容类。
- 后续每次 `Release` 继续从超额类回收空闲份额，直到达到目标。
- 单调不变量为 `sum(assigned) == hardLimit` 且 `used <= assigned`。

服务默认每秒采样一次请求形态，以 70% 旧份额、30% 新观测值平滑重排；也可关闭自适应并通过控制面手动设置。

### 优先级

等待队列按 `high`、`normal`、`low` 三级 FCFS 授予释放出的容量。低优先级最长等待 10 秒，超时返回 `timeout`；高/普通优先级默认最长等待 30 秒。活跃请求的租约不会被低优先级或重排抢占。

## 构建与测试

```bash
make build
make test
make bench
```

`make test` 包含竞态检测，覆盖活动租约不可回收、高优先级先获容量、并发重排与释放、低优先级超时、协议编解码和服务集成。

## 运行

```bash
./bin/stacksrv \
  -listen unix:///tmp/stackbudget.sock \
  -control 127.0.0.1:19097 \
  -budget-mb 512 \
  -adaptive=true
```

控制面：

- `GET /healthz`：健康检查。
- `GET /metrics`：预算快照、请求计数、连接数、峰值栈内存与 RSS。
- `GET /budget`：当前栈类份额和自适应状态。
- `PUT /budget`：运行中重排，例如：

```bash
curl -sS -X PUT http://127.0.0.1:19097/budget \
  -H 'content-type: application/json' \
  -d '{"shares":{"compact":0.50,"standard":0.30,"deep":0.20},"adaptive":false}'
```

数据面为固定 32 字节帧。请求包含 `opcode`、优先级、栈类、模拟工作量、栈探测深度和请求 ID；响应包含状态、请求 ID、服务端耗时与租约字节数。实现见 `internal/protocol/frame.go`。

## 压测说明

`stackload` 先建立并预检全部长连接，再同步发送请求。例如：

```bash
./bin/stackload \
  -addr unix:///tmp/stackbudget.sock \
  -control 127.0.0.1:19097 \
  -connections 4096 \
  -requests 100000 \
  -work-us 0 \
  -min-success 0.9999 \
  -max-p99 180ms \
  -max-stack-mb 512
```

报告同时给出客户端端到端延迟和服务端自报执行延迟。栈内存取 Go 运行时 `StackInuse` 的峰值，即所有 goroutine 栈的常驻字节数；进程 RSS 单独报告，用于区分栈预算和其他堆开销。
