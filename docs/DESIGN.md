# 分层握手准入设计

## 1. 目标与口径

网关需要同时满足两类互相冲突的需求：

1. 低等级客户端可以长时间握手甚至故意保持半开连接，但不能占满握手资源，
   也不能影响健康客户端的连接建立。
2. 服务端推送和存量长连接必须继续工作；调整握手策略不能关闭任何已有会话。

本文把“健康握手”定义为 premium/standard 交互流量。它们的目标是成功率
≥ 99.95%、建立时延 p99 ≤ 120 ms。low 是显式尽力而为等级，新连接最多排队
2 秒，超时返回可重试错误；其排队时间不计入交互等级的 p99 预算。

所有时延从请求进入准入控制器开始，包含排队和握手服务。内核 accept 队列之前的
网络排队、客户端 TLS 实现开销不在本模型内。

## 2. 数据路径

```text
accept -> classify tier -> Acquire(tier)
                              |
                              +-- reserved floor + elastic quota
                              +-- global 384 MiB buffer ledger
                              |
                              v
                      TLS/HTTP handshake
                              |
                 success -----+----- failure
                    |                 |
              create Session     release buffer
                    |
                    v
             push lane (reserved workers)
```

`Controller` 只管理新握手的 scratch buffer。`Lease.Release` 释放的是握手缓冲，
不是连接。`Gateway` 在握手成功后才把 `Session` 写入独立的会话表；后续推送只
检查会话表并进入 `PushDispatcher`，不会再次获取握手额度。

## 3. 配额模型

设全局可并行握手容量为 `C`，每个等级 `i` 的保底份额为 `f_i`、最大份额为
`m_i`、权重为 `w_i`。默认值：

| 等级 | 权重 | 保底 | 上限 | 排队上限 |
| --- | ---: | ---: | ---: | ---: |
| premium | 4 | 10% | 60% | 1 s |
| standard | 2 | 10% | 45% | 1 s |
| low | 1 | 5% | 30% | 2 s |

保底槽位先算出来并保留，剩余容量根据当前 `active + queued` 的需求分配，
单档不超过最大份额。这样即使 low 队列无限增长，也只能进入自己的保底和
允许的弹性额度。

自适应模式再乘一个慢握手压力：

```text
pressure_i = clamp(slow_target_i / ewma_service_i, 0.10, 1.0)
weight_i   = w_i * pressure_i * (1 + min(queued_i / active_i, 2))
```

`ewma_service_i` 是该等级最近完成握手的服务时延指数滑动平均。慢握手完成后，
压力下降，后续新握手额度立即向保底值收敛。固定模式令 `pressure_i = 1`，因此
可以用于 A/B、回滚或容量排障。`Reconfigure` 在一次互斥临界区内替换策略并推进
`PolicyEpoch`；已有租约保持原预留，不因新额度而被撤销。

## 4. 内存硬上限

默认每个活跃握手占 `B = 256 KiB`，每个排队请求占 `Q = 4 KiB`，总账本为
`L = 384 MiB`。全局并行容量为：

```text
C = min(MaxConcurrent, floor(L / B))
```

入队前尝试原子预留 `Q`；准入时先释放 `Q`，再预留 `B`。因此任何时刻：

```text
active * B + queued * Q <= L
```

账本使用 CAS 更新并记录高水位。达到上限时，新请求直接返回 `ErrMemoryBudget`，
不会先分配再回收，也不会为了腾空间关闭存量会话。默认参数下
`floor(384 MiB / 256 KiB) = 1,536` 个活跃握手。

## 5. 等待、超时与公平性

- 每个请求从进入队列时启动自己的超时计时器。
- low 默认 2 秒；超时立即从队列移除并释放信封。
- `Acquire` 返回后的租约不受超时影响，必须由调用方在握手结束时 `Release`。
- 上下文取消与超时使用同一套撤销路径，避免“已超时但仍占槽”的竞态泄漏。
- 等待中的请求若在超时瞬间被准入，撤销路径会回收刚获得的租约，调用方仍收到
  超时错误。

仿真使用 FIFO 队列验证边界；生产实现可替换为加权公平队列，但必须保持
“新请求不得关闭存量会话”和“低等级等待不超过 2 秒”两个不变量。

## 6. 会话与推送隔离

`Gateway` 的会话表与准入控制器完全分离：

- `Handshake` 成功后才登记 `Session`。
- `Reconfigure`、`SetMode` 只调用准入控制器。
- 准入路径没有删除会话的 API。
- `PushDispatcher` 拥有固定 worker 和独立有界队列，不使用握手信号量。
- 推送失败只影响该条 push，不会反向关闭会话。

因此握手饱和、慢握手洪峰和热更新都不会消耗推送 worker，也不会使已有连接失效。

## 7. 并发正确性

准入控制器用一把互斥锁保护队列、活跃计数、配额和账本决策，关键不变量为：

1. `active <= capacity`。
2. `bufferInUse <= handshakeBudget`。
3. 每个队列项最多有一个 `list.Element`，超时与准入不能重复扣减。
4. 每个租约最多释放一次，由原子 `released` 标志保证。
5. 策略更新只影响后续 `dispatch`，不修改任何已发租约。
6. `Close` 只清空等待队列并允许已授予租约正常释放；不会强制关闭会话。

`go test -race ./gateway` 覆盖并发准入、预算、超时、热更新和推送隔离。

## 8. 验收仿真

确定性事件仿真预加载以下事件：

- premium 600 次/秒、服务时延 25-45 ms；
- standard 900 次/秒、服务时延 40-70 ms；
- low 慢握手 5,000 次/秒，持续 6 秒，服务时延 800-1,100 ms；
- 8,000 条/秒服务端推送；
- 100,000 个存量会话；
- 第 3 秒从固定模式切到自适应模式。

事件按虚拟时间排序，不使用真实 `sleep`。健康时延直方图统计排队加握手服务；
缓冲峰值直接来自与生产控制器相同的账本公式；低等级等待来自每个请求的
入队到准入或超时时间。

默认结果：

```text
healthy success     100.00%
healthy p99          69.54 ms
buffer peak         147.88 / 384 MB
low max wait        2.000 s
closed sessions     0
push success        100.00%, p99 7.95 ms
low quota range     77..460
```

`cmd/gateway-sim` 将结果写到 `artifacts/handshake-benchmark.json`，任一检查失败
即以非零码退出。

## 9. 生产映射

- 将 `Acquire` 放在 accept 之后、TLS/HTTP2 握手之前；租约覆盖完整握手阶段。
- 等级来自已认证的租户标识或边缘网关注入的签名属性，不能直接信任客户端自报。
- scratch buffer 的 `B` 必须按实际 TLS 库上限设置；若使用共享 arena，可把
  `B` 改为 arena slot 大小，但账本公式和上限不变。
- `ewma_service` 的观测应使用成功和失败握手的服务时间；恶意慢握手会自然压低
  其等级弹性额度。
- 推送 worker 建议绑定独立 goroutine pool，并继续使用每会话有界发送队列。
- 低等级超时返回 HTTP 503/自定义 busy 码，客户端按指数退避重试；不要在网关内
  无限重排队。

## 10. 取舍与后续

- 本实现是语言无关策略的 Go 参考模型，不包含真实 accept、TLS 和网络栈。
- 默认配额适合交互流量占主导的网关；若 low 是主要收入流量，可提高其保底份额，
  但仍需保留 premium/standard 的绝对保底。
- 生产化应补充每租户/每 IP 的并发上限和握手阶段超时，避免单一客户端用大量
  合法连接淹没队列。
- 建议把 `Snapshot` 的缓冲、配额、超时和成功率接入监控；当 low 超时持续上升时，
  先扩容或调高 low 保底，而不是关闭存量会话。
