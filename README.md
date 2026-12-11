# netd — 运行中可切换接收缓冲档位的在线网络服务

`netd` 是一个 Go 实现的在线 TCP 网络服务，小请求突发与大块传输共享同一入口
内存预算，接收缓冲档位（tier）可在**不重启、不中断在途连接**的前提下运行时
切换。

## 需求与实现对应

| 需求 | 实现 | 验证 |
| --- | --- | --- |
| 运行中切换接收缓冲自适应档位，不重启 | `internal/bufpool` 原子切换档位，仅影响新分配；在途缓冲归还时按新档位回收 | `POST /tier`、`TestRuntimeTierSwitchNoRestart`、`cmd/e2e` |
| 小请求突发与大块传输共享入口内存 | 全局加权预算（默认 256 MiB）+ 分尺寸级空闲链表，所有连接共用一个池 | `TestConcurrentGetPutWithinBudget` |
| 跨连接串流为零 | 每连接独立 `connState` 重组状态，缓冲从共享池借用但不跨连接共享数据 | `TestConnectionIsolation` |
| 截断帧为零 | 帧头/负载均用 `io.ReadFull`，任何不完整读取返回 `ErrTruncated` 并计指标，绝不投递半成品 | `TestTruncatedFrameRejected`、帧层单测 |
| 小请求 p99 ≤ 80 ms | 高优先级双通道调度，小请求始终插队；实测 p99 ≈ 1–2 ms | `cmd/bench -mode=small` |
| 大块吞吐 ≥ 基线 75% | 256 KiB 分帧 + 池化零拷贝流式回写；实测自适应/大档位比 ≈ 1.1–1.5 | `cmd/bench -mode=bulk` |
| 低优先级大块最多延后 8 秒 | 看门狗在 6.5 s 后将滞留低优先级任务提升为紧急，优先于普通高优先级 | `TestLowPriorityDefersUnderSaturationAndHonorsBound` |
| RSS 峰值 ≤ 512 MiB | 池预算 256 MiB + Go 软内存上限 448 MiB；负载期峰值采样实测 ≈ 140 MiB | `cmd/bench -mode=rss` |

## 目录结构

```
cmd/netd     服务主程序（数据面 + HTTP 管理面）
cmd/bench    验收压测：p99、吞吐基线比、延后冒烟、RSS 峰值
cmd/e2e      对运行中实例做档位切换与流量验证
internal/frame     长度前缀二进制帧协议（magic/标志/优先级/CRC32）
internal/bufpool   运行时可切换档位的共享入口缓冲池
internal/sched     双优先级调度器与 8 秒兜底提升
internal/server    连接生命周期、帧重组、连接隔离与流式回写
internal/client    帧协议客户端
internal/admin     HTTP 控制面（档位切换、状态、指标）
scripts     verify.sh（全量验收）、e2e.sh（真实二进制端到端）
```

## 帧协议

8 字节定长头 + 负载，多字节整数均为大端：

| 偏移 | 字段 | 说明 |
| --- | --- | --- |
| 0 | uint16 magic | 固定 `0x4E44` |
| 2 | uint8 flags | `0x01` EOF、`0x02` CRC32、`0x04` 错误帧 |
| 3 | uint8 priority | `0` 高优先级（小请求）/ `1` 低优先级（大块） |
| 4 | uint32 length | 线上负载长度（含可选 4 字节 CRC） |

单条逻辑消息可由多帧组成，仅末帧带 EOF；服务端按连接独立重组，超过
`MaxMessage` 直接拒绝。

## 缓冲档位

| 档位 | 尺寸级 |
| --- | --- |
| `small` | 512 B、1 KiB、4 KiB |
| `adaptive`（默认） | 上述 + 64 KiB、256 KiB |
| `large` | 上述 + 1 MiB |

切换档位会立即排空新档位不再使用的空闲链表并归还预算；已借出的缓冲依然
有效，归还时若不属于当前档位则直接回收预算。

## 快速开始

```bash
# 全量验收（竞态检测 + 压测指标）
./scripts/verify.sh

# 真实二进制端到端（运行中切换档位不重启）
./scripts/e2e.sh

# 单独运行服务
go run ./cmd/netd -listen 127.0.0.1:9101 -admin 127.0.0.1:9102

# 运行中切换档位
curl -s -X POST 127.0.0.1:9102/tier -d '{"tier":"small"}'
curl -s 127.0.0.1:9102/metrics
```

## 实测结果（本机 loopback）

```
[PASS] small: n=1600 p99≈1.7ms（上限 80ms）
[PASS] bulk:  adaptive/large 吞吐比 ≈ 1.1–1.5（下限 0.75）
[PASS] defer-smoke: 洪泛下低优先级完成 < 8s，无截断/协议错误
[PASS] rss:   峰值 ≈ 140 MiB（上限 512 MiB）
```

8 秒延后上限的确定性保证由 `internal/sched` 的注入时钟单测覆盖：模拟所有
worker 被高优先级任务占满，低优先级任务在阈值后被看门狗提升并在预算内执行。
