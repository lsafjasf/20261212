# 跨区域请求配额临时借用与归还

这是一个零第三方依赖的 Go 可执行协议模型，实现低负载区域向高负载区域
临时借出窗口额度、借入区域在本地硬上限内放行、结束后精确归还/结算。
模型覆盖并发准入、窗口旋转、借用授权、部分消费结算、幂等归还、异步收敛
和机器可判定的 SLO 压测。

## 验收结果

本机命令：

```bash
go run ./cmd/quota-bench
```

环境为 Linux/WSL2、20 个逻辑核、Go 1.27.4；默认每个吞吐场景使用 20 worker、
每 worker 100,000 次 `Allow`。最近一次报告见 `artifacts/quota-report.json`：

| 验收项 | 目标 | 实测 |
| --- | ---: | ---: |
| 百万次窗口切换计数偏差 | 0 | 接受/拒绝偏差均为 0；切换耗时约 103 ms |
| 借入区域超额放行 | 0 | 200,000 次洪峰中仅放行硬上限 5,000 次，超额 0 |
| 归还后负余额 | 0 | 区域账本、Broker、租约和授权扫描违例 0 |
| 跨区配额收敛 | ≤ 12 s | 6 笔贷款、120,000 次借入流量下约 180 ms |
| 高峰期写入吞吐 | ≥ 基线 75% | 借用路径约 4.41M ops/s，基线约 4.75M ops/s，比值 0.929 |
| 进程内存 | ≤ 256 MiB | 采样峰值 RSS 约 10.4 MiB |

压测程序对任一硬指标不达标都会以非零退出码结束；`all_checks_passed=true`
写入 JSON 报告。性能数字随机器负载变化，生产验收应在目标环境用同一命令重测。

## 需求到实现

| 需求 | 实现位置 | 保证方式 |
| --- | --- | --- |
| 低负载区域让出空闲额度 | `internal/quota/manager.go`、`broker.go` | 借出前在 lender 窗口账本原子预留全额授权 |
| 高负载区域临时借用 | `internal/quota/lease.go`、`manager.go` | Borrower 本地安装独立原子租约，热路径无跨区 RPC |
| 不超卖 | `internal/quota/ledger.go`、`invariants.go` | `OwnUsed + ExternalUsed + LentReserved <= Base`，租约 CAS 不超过授权额 |
| 超额放行为零 | `cmd/quota-bench/safety.go`、`protocol_test.go` | 远超容量的并发洪峰后，放行数恰好等于本地配额加贷款额 |
| 归还后负余额为零 | `Manager.Return`、`Broker.SettleGrant` | 消费 C 与未用 U 满足 `C+U=Amount`；先结算账本再关闭授权，归还幂等 |
| 12 秒内收敛 | `internal/quota/convergence.go` | 异步批处理归还、25 ms 对账周期、模拟 25 ms 链路时延和 12 s 截止时间 |
| 百万窗口切换偏差为零 | `Ledger.Rotate`、`ledger_test.go` | 旋转写锁等待准入读屏障，旧窗口计数器整体归档，累计值逐次相加 |
| 吞吐不低于基线 75% | `cmd/quota-bench/load.go` | 相同 worker/请求数对比本地 Manager 与启用借用 Manager |
| 内存不超过 256 MB | `cmd/quota-bench/memory.go` | 不保留逐请求日志；租约/授权为有界控制面状态，后台采样峰值 RSS |

## 核心账务不变量

每个区域的每个逻辑窗口维护：

- `Base`：该区域在当前窗口的原始配额；
- `OwnUsed`：本区域自身请求已消费的配额；
- `ExternalUsed`：已结算的借入请求对本区域配额的消费；
- `LentReserved`：当前有效借出授权的全额预留；
- Borrower 侧的 `BorrowGranted`、`BorrowConsumed` 和每个 `Lease.Remaining`。

Lender 侧始终满足：

```text
OwnUsed + ExternalUsed + LentReserved <= Base
Free = Base - OwnUsed - ExternalUsed - LentReserved >= 0
```

Borrower 侧始终满足：

```text
OwnUsed <= Base
Accepted <= Base + sum(active grant amounts)
每个 Lease.Consumed + Lease.Remaining = Grant.Amount
```

借用发放顺序是：先在 Lender 本地账本通过 CAS 预留 `X`，再由 Broker 创建
`active` Grant 并更新控制面账户，最后在 Borrower 安装硬上限租约。任何一步
失败都会回滚预留或结算授权，不会留下只在一侧可见的额度。

归还时，`Manager.Return` 先获取准入读写屏障，等待所有在途 `Allow` 返回；
随后从租约读出最终消费 `C` 和未用 `U=X-C`。Lender 把全额 `X` 的借出预留
移除，并把 `C` 转入 `ExternalUsed`；Broker 同步记录 `Consumed=C`、
`Unused=U`。因此已消费部分不会被重复释放，未用部分立即回到可借/可用余额，
且任何账户都不会变成负数。重复归还直接返回首次结算结果，不二次记账。

## 窗口切换与计数精度

`Ledger` 使用原子指针发布当前 `Window`，旋转时获取 `rotateMu` 写锁；
准入路径持有同一把 `sync.RWMutex` 的读锁，因此旋转不会漏掉已完成的准入。
旧窗口的接受、拒绝、自身消费、外部消费、借出预留和借用计数在旋转时一次性
加入累计值，然后安装全新零计数窗口。百万次测试每次切换后执行固定流量并
独立累计期望值，最终比较 `TotalAccepted/TotalRejected/RotationCount`，
偏差必须全部为零。

## 运行与验证

```bash
gofmt -w cmd internal
go vet ./...
go test ./... -count=1
go test -race ./... -count=1
make bench
./scripts/verify.sh
```

常用压测参数：

```bash
go run ./cmd/quota-bench \
  -switches=1000000 \
  -workers=20 \
  -requests-per-worker=100000 \
  -convergence-loans=6 \
  -convergence-traffic=20000 \
  -convergence-latency-ms=25 \
  -output=artifacts/quota-report.json
```

使用 `-output=-` 可将报告直接输出到 stdout。程序退出码为 0 表示全部 SLO
通过；退出码 1 表示有指标不达标，JSON 的 `checks` 和 `failure_reasons`
给出具体失败项。

## 代码结构

```text
internal/quota/model.go        配置、ID、快照、授权和错误类型
internal/quota/ledger.go       窗口账本、原子 CAS、旋转归档和准入
internal/quota/lease.go        Borrower 侧独立原子租约与租约池
internal/quota/broker.go       跨区授权台账、账户和幂等结算状态机
internal/quota/manager.go      借/还/准入编排与并发屏障
internal/quota/convergence.go  异步归还、模拟时延和 12 秒收敛场景
internal/quota/invariants.go   全量非负/不超卖不变量校验
internal/quota/*_test.go       确定性反例、并发、竞态和百万切换测试
cmd/quota-bench/main.go        SLO 汇总与 JSON 报告
cmd/quota-bench/load.go         百万旋转审计和基线/借用吞吐对比
cmd/quota-bench/safety.go      超额洪峰与归还负余额探针
cmd/quota-bench/memory.go      /proc RSS 峰值采样
scripts/verify.sh              格式化、vet、测试、race 和压测一键验收
```

## 生产化边界

本仓库是可执行协议模型，不是完整的多机房持久化配额系统。上线时应保留同一组
状态转换和不变量，并补充：

- Broker/授权台账放入共识组或带 WAL 的持久化控制面；
- 跨区域消息使用可重试 RPC、幂等 Grant ID 和超时补偿；
- 窗口 epoch 与租约 TTL 绑定，区域故障时自动结算或过期；
- 用真实网关入口和网络 RTT 重测 12 秒收敛与吞吐比；
- 对控制面和数据面分别设置配额、队列和内存上限，避免异常消息导致状态无限增长。
