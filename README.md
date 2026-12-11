# 分代内存池分配服务

零外部依赖的 Go 分配服务。运行时可通过 HTTP 在不重启进程的情况下切换小对象/
大对象配额；旧对象保持在原地址，字节内容不会被复制、清零或重写。

## 快速开始

```bash
go test ./...
go build -o bin/arena-service ./cmd/arena-service
go build -o bin/arena-bench ./cmd/arena-bench

./bin/arena-service -listen 127.0.0.1:8080
```

默认配置：

| 配置 | 默认值 |
| --- | --- |
| 小对象配额 | 256 MiB |
| 大对象配额 | 128 MiB |
| 小/大分界 | 64 KiB |
| 已映射 slab 上限 | 384 MiB |
| 单对象上限 | 8 MiB |
| 单次准入最长等待 | 8 s |

映射上限低于 640 MiB 验收线，为 Go 运行时、10 万 goroutine 栈和 HTTP 缓冲预留
约 256 MiB。

## HTTP API

### 分配并生成确定性内容

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/allocate \
  -H 'Content-Type: application/json' \
  -d '{"size":131072,"seed":12345,"ttl_ms":60000,"wait_ms":8000}'
```

返回对象 ID、世代、区域、种子和 FNV-1a 校验和。`wait_ms` 可省略，默认最多等待
8 秒；服务会把值钳制在 8 秒以内。

### 在线换挡

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/reconfigure \
  -H 'Content-Type: application/json' \
  -d '{"small_capacity":33554432,"large_capacity":368050176}'
```

调用同步发布新的活跃世代。旧世代继续服务已分配对象，最后一个对象释放后自动回收，
整个过程不停止监听、不搬移数据。

### 取回、校验和释放

```bash
curl -sS http://127.0.0.1:8080/v1/objects/1 -o object.bin
curl -sS http://127.0.0.1:8080/v1/verify/1
curl -sS -X POST http://127.0.0.1:8080/v1/release \
  -H 'Content-Type: application/json' -d '{"id":1}'
```

其他接口：`GET /healthz`、`GET /v1/stats`。

## 换挡不变量

- 世代配置不可变。换挡创建新世代并原子替换活跃指针，旧世代按引用计数延迟回收。
- 每个活跃对象记录所属世代；换挡不遍历、不复制、不清除任何存活对象。
- 返回切片容量严格等于请求大小，写入边界不会侵入相邻对象。
- 热路径使用“尺寸类 × 12 分片锁”，跨分片并发分配；容量配额用 CAS 原子预留。
- 物理 slab 使用独立 `mmap`，空 slab 立即 `munmap`，避免换挡后空闲区域滞留 RSS。
- 配额不足时通过广播通道唤醒等待者；等待截止时间硬限制为 8 秒。

## 验收压测

```bash
go run ./cmd/arena-bench
```

压测同时启动 100,000 个 goroutine 提交分配任务；后台每 500 µs 交替把配额切为
`32 MiB / 352 MiB` 与 `352 MiB / 32 MiB`。流量按阶段在 0.5% 与 2% 大对象
（64–112 KiB）之间突变。每个对象写入确定性内容，在换挡窗口后逐字节复核。

本机单次结果（20 vCPU，Linux/WSL2）：

| 指标 | 结果 | 门槛 |
| --- | ---: | ---: |
| 并发任务 | 100,000 | 100,000 |
| 分配失败 | 0 | 失败率 < 0.001% |
| p99 延迟 | 27.309 ms | ≤ 160 ms |
| 内容不一致 | 0 | 0 |
| 换挡次数 | 154 | > 0 |
| 大对象延后 | 150.38 ms | ≤ 8 s |
| RSS 峰值 | 101.1 MiB | ≤ 640 MiB |

更高频换挡场景（对象存活 2 ms、每 250 µs 换挡）同样通过：p99 4.161 ms，
RSS 峰值 79.8 MiB，失败 0，内容不一致 0。原始结果见
`docs/benchmark.json` 与 `docs/benchmark-stress.json`。

```bash
go run ./cmd/arena-bench -hold 2ms -reconfigure 250us
```

## 目录

```text
cmd/arena-service/   HTTP 服务入口
cmd/arena-bench/     10 万并发验收程序
internal/pool/       分代 slab 池、原子配额、等待与 RSS 统计
internal/service/    对象生命周期、TTL、HTTP 路由
internal/content/    确定性内容生成与校验
internal/harness/    并发压测、延迟分位、RSS 采样
```

## 运维约束

- `small_capacity + large_capacity` 不得超过 `committed_capacity`。
- `committed_capacity` 必须位于 8 MiB 到 576 MiB；默认 384 MiB，以保证 640 MiB
  RSS 目标。若手动调高，应同时监控 `/v1/stats` 中的 `rss_bytes`。
- 同一对象在调用 `Close` 前必须处于有效生命周期内；服务优雅退出会先停止接收请求、
  等待在途请求结束，再释放对象和池。
