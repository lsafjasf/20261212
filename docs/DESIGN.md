# 运行时访问审计策略切换设计

## 目标与约束

| 约束 | 指标 |
| --- | --- |
| 版本一致性 | 同一请求只应用一个策略版本，不允许跨版本 |
| 漏记 / 错记 | 均为 0 |
| 切换耗时 | 单次切换 ≤ 2 s |
| 错误请求率 | < 0.05%（500 ppm） |
| 额外 CPU | ≤ 10% |
| 审计延迟 | p99 ≤ 150 ms |

## 核心思路：不可变快照 + 原子发布 + 请求级钉住

策略切换本质上是一个读多写一的并发问题。设计避开"加锁读策略"和
"原地改配置"两条容易出错的路，采用三个原语：

1. **不可变快照（`Snapshot`）**：每次下发的 `Policy` 在切换前一次性
   编译、校验为不可变 `Snapshot`，路径 glob 预解析、采样阈值预算好。
   热路径上不做任何解析或分配。
2. **原子指针发布（`atomic.Pointer[refSnapshot]`）**：切换只是一次
   原子 store，读者全程无锁。store 之后新请求必然看到新版本，之前的
   请求继续持有旧快照指针。
3. **请求级引用钉住（`Scope`）**：请求进入时 `Acquire` 对当前快照
   引用计数 +1，`defer Release()` 释放。在 Scope 生命周期内，即使发生
   多次切换，决策始终来自同一个不可变快照。

### 为什么同一请求不会看到两个版本

`Acquire` 在增加引用计数后二次校验指针未变，若恰好被切换则释放并重试；
成功后拿到的 `refSnapshot` 永不被修改、也不会被提前回收。请求内所有
`Evaluate/Record` 都通过这个固定指针读取，因此版本在请求开始时即被
钉死，物理上不可能在请求中途漂移。

### 旧版本何时回收（无 ABA、无误回收）

`refSnapshot` 携带引用计数、`retired` 标记和一次性关闭的 `done`：

- 切换时旧快照标记 retired，并释放管理器自身持有的 1 个引用。
- 只有 `retired == true` 且引用归零，才关闭 `done`；`closed` 用 CAS
  保证 close 仅发生一次。活跃快照在 Acquire 重试窗口可能瞬时归零，但
  未 retired 不会触发回收，从而避免 close-of-closed-channel。
- `Switch` 内做有界等待（`drainTimeout = 500ms`）让常规情况同步回收；
  超时则交给后台 reaper（50ms 轮询），保证切换永不被慢请求拖过 SLO。

## 正确性保证如何对应"零漏记、零错记"

- **零错记**：事件 `Event` 是值拷贝，带上决策时的 `PolicyVersion` 与
  `RuleID`，不回指快照。快照回收后历史事件仍然自洽。并发测试用独立
  sink 逐条反查 `rule-v{version}`，任何版本/规则错配都会失败。
- **零漏记**：sink 满或写入失败时返回错误而不是静默丢弃；引擎计数
  `WriteErrors/Errors` 并把错误上抛，由调用方决定失败请求重试。内存
  sink 在容量满时显式返回 `ErrSinkFull`。
- **fail-closed**：无策略加载时 `Acquire` 返回 `ErrNoPolicy` 并计入
  错误，绝不在没有策略的情况下"放行不审计"。
- **单调性**：新版本号必须严格大于当前版本，否则 `Switch` 拒绝且不
  改变线上版本，防止乱序下发导致回退。
- **采样确定性**：采样基于 `(requestID, ruleID)` 的 FNV-1a 哈希取桶，
  同一请求在同一版本下重试得到一致结论；哈希内联实现，热路径零分配。

## 性能设计

- 热路径无锁：Acquire/Release 仅两次原子操作，基准测试 0 分配、
  约 14–16 ns/op。
- `Scope` 通过 `sync.Pool` 复用；路径匹配预编译为段匹配器，避免每
  请求调用 `path.Match` 解析字符串。
- 切换是一次原子 store + 有界回收，实测亚毫秒级（见下）。
- 慢请求不阻塞切换：有界 drain 加后台 reaper，切换对在途请求无感知。

## 验证方式

- 单元/并发测试（`go test ./... -race`）覆盖版本钉住、跨多次切换的
  在途请求、单调版本、fail-closed、sink 故障计数、回收时机、采样
  确定性等，语句覆盖率约 88%。
- 端到端 SLO 程序 `cmd/auditdemo` 在 20 个 worker、数百万请求、数百
  次切换下独立核对每条事件，并输出 p99、切换延迟、错误率、CPU 对照。
  CPU 对照采用"相同模拟业务工作量 ± 审计引擎"的配对采样，预热后取
  5 轮中位数，避免调度噪声。

典型结果（本机 20 核）：

```
events recorded     : 3000000  expected: 3000000
wrong records       : 0
request errors      : 0 (0 ppm; SLO <500 ppm)
switch max latency  : ~0.4 ms (SLO 2 s)
audit p99           : ~105 us (SLO 150 ms)
marginal CPU median : ~6-7% (SLO +10%)
```

## 接入方式

```go
mgr := audit.NewManager()
defer mgr.Close()
mgr.Publish(mustCompile(initialPolicy))
eng := audit.NewEngine(mgr, durableSink)

// 每个请求：
d, err := eng.AuditRequest(audit.Request{ID: rid, Method: m, Path: p})

// 控制面下发新策略：
mgr.Switch(newPolicy.Compile()) // 原子切换，不影响在途请求
```

生产环境把 `Sink` 替换为带持久化/批量发送的实现即可；只要 `Write`
在失败时返回错误，零漏记与错误率语义保持不变。
