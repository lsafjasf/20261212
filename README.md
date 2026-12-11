# 直接读取回退存储服务

零外部依赖的 Go 存储服务。批量扫描在运行中遇到不支持的对齐方式时，会
自动切换到直接读取（direct read）回退模式并继续完成扫描；在线小读走独立
调度车道，不被后台扫描拖累，整个切换过程不重启进程、不重读任何字节。

## 快速开始

```bash
go test ./...
go build -o bin/fallback-service ./cmd/fallback-service
go build -o bin/fallback-bench ./cmd/fallback-bench

./bin/fallback-service -listen 127.0.0.1:8080
```

默认卷为 128 MiB，extent 表由 4 个现代 4 KiB 对齐 extent 与 4 个历史
512 字节对齐 extent 交替组成。驻留数据上限 320 MiB，为 Go 运行时和栈预留
空间后，进程 RSS 验收线为 384 MiB。

## 读取策略

| 模式 | 行为 |
| --- | --- |
| `aligned` | 仅服务完全落在 4 KiB 对齐 extent 内的读，走加速快路径 |
| `direct` | 直接读取任意对齐的 extent，单块设备成本约为快路径的 1.45 倍 |

模式以原子指针发布，切换对在途请求无影响。在线小读命中历史 extent 时只对
本次读走 direct，不改变全局模式；只有批量扫描触发的切换才会发布新模式。

## 扫描回退与零重复读

扫描器持有单调递增游标，每次读取一个 1 MiB 对齐块：

1. 快路径先做纯元数据对齐判断，不支持时**不会产生任何物理 I/O**。
2. 首次遇到不支持的对齐，原子发布 `direct` 模式，并对同一区间重试一次。
3. 游标只在物理读成功后推进，因此每个逻辑字节最多被物理读取一次。

验收以设备物理读计数器为准：完整扫描后 `physical_bytes` 严格等于卷大小，
`duplicate_rereads` 恒为零。

## 调度隔离

调度器提供两条独立信号量车道：

- 在线车道（默认 8 许可）：只承载 64 KiB 以内的交互式小读，永远不排在
  扫描请求之后。
- 扫描车道（默认 16 许可）：承载批量扫描，占满时只阻塞后续扫描。

## HTTP API

```bash
# 查询/在线切换读取模式
curl -sS 127.0.0.1:8080/v1/mode
curl -sS -X POST 127.0.0.1:8080/v1/mode -d '{"mode":"direct"}'

# 在线小读（长度上限 64 KiB）
curl -sS '127.0.0.1:8080/v1/read?offset=0&length=4096' -o block.bin

# 创建批量扫描并逐块拉取，直到响应 completed=true
curl -sS -X POST 127.0.0.1:8080/v1/scans \
  -d '{"offset":0,"length":134217728,"chunk":1048576}'
curl -sS -X POST 127.0.0.1:8080/v1/scans/next -d '{"scan_id":"scan-1"}'
curl -sS -X DELETE 127.0.0.1:8080/v1/scans -d '{"scan_id":"scan-1"}'

# 计数器与驻留内存
curl -sS 127.0.0.1:8080/v1/stats
```

扫描会话空闲 2 分钟后由 janitor 自动回收。错误响应统一为
`{"error","message"}`，对齐不支持返回 409，越界返回 416，驻留预算耗尽
返回 507。

## 验收

`./bin/fallback-bench`（或 `make bench`）在 128 MiB 混合卷上同时施加
12.8 万次在线小读与全量扫描，最新报告见 `docs/benchmark.json`：

| 指标 | 要求 | 实测 |
| --- | --- | --- |
| 在线小读 p99 | ≤ 75 ms | 约 5 ms |
| 合法扫描完成率 | 100% | 100% |
| 回退期间重复读 | 0 | 0 |
| RSS 峰值 | ≤ 384 MiB | 约 299 MiB |
| 回退吞吐 / 基线 | ≥ 65% | 约 69% |
| 内容校验 | 零不匹配 | 零不匹配 |

吞吐按设备模拟 I/O 服务时间计量（快路径 100 µs/块、direct 145 µs/块），
墙钟时间仅用于在线延迟分位，避免内存设备缓存命中掩盖两条路径的成本差。

## 目录结构

```
cmd/fallback-service/   HTTP 服务入口
cmd/fallback-bench/     验收压测入口，输出 JSON 报告
internal/storage/       块设备、extent 表、对齐规则、确定性数据
internal/engine/        模式切换、双车道调度、扫描游标与回退
internal/service/       HTTP 路由与扫描会话管理
internal/harness/       压测工作负载、RSS 采样、指标判定
internal/app/           卷与引擎装配
```
