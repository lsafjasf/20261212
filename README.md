# fdguard

运行中文件句柄压力治理服务。它把文件打开分成高优先级健康请求和低优先级批量任务两类，在连接数与文件访问同时升高时保持可预测容量。

## 容量模型

- `baseline` 是容量基线。显式设置 `-baseline-fds` 时使用该值；自动模式下按 `ceil(min-headroom / 0.2)` 反推基线，使 120% 上限内至少留出请求的余量。
- `cap = floor(baseline * ratio)`，默认 `ratio = 1.2`，且启动参数拒绝任何大于 1.2 的配置。
- 连接预算默认为动态余量减去健康保留额度，健康文件请求始终留有独立空间；连接接近饱和时低优先级请求快速返回 `429`，让连接槽优先服务健康流量。
- 健康请求使用单独的保留额度。低优先级任务只能使用非保留部分，不能挤占健康请求的容量。
- 低优先级任务可以排队等待；超过 `-low-priority-wait` 后返回 `429` 和 `Retry-After`，不是强制失败或回收。
- 健康请求在保留额度内直接打开；只有总预算真正耗尽时才短暂等待，超过 `-high-priority-wait` 才返回 `503`。
- 治理器没有句柄回收器。`Lease` 打开后只由接收方关闭，排队、限流和关闭流程都不会触碰已打开的句柄。

自动模式默认 `-min-headroom-fds=256`，因此基线为 1280、上限为 1536。生产环境应通过 `-baseline-fds` 填写部署容量基线；服务同时受 `RLIMIT_NOFILE` 保护（默认扣除 16 个安全句柄）。

## 运行

```bash
mkdir -p data
printf 'payload\n' > data/payload.txt
go run ./cmd/fdguard \
  -listen 127.0.0.1:8080 \
  -file-root ./data \
  -baseline-fds 1000
```

此时 `cap=1200`、连接预算为 160、健康保留额度为 40。主要参数也可通过环境变量设置：

| 参数 | 环境变量 | 默认值 |
| --- | --- | --- |
| `-baseline-fds` | `FDGUARD_BASELINE_FDS` | `0`，自动推导 |
| `-max-fd-ratio` | `FDGUARD_MAX_FD_RATIO` | `1.2` |
| `-min-headroom-fds` | `FDGUARD_MIN_HEADROOM_FDS` | `256` |
| `-max-connections` | `FDGUARD_MAX_CONNECTIONS` | 动态余量减去健康保留额度 |
| `-low-priority-wait` | `FDGUARD_LOW_PRIORITY_WAIT` | `2s` |
| `-high-priority-wait` | `FDGUARD_HIGH_PRIORITY_WAIT` | `500ms` |
| `-sample-interval` | `FDGUARD_SAMPLE_INTERVAL` | `50ms` |

## HTTP 接口

- `GET /healthz`：不打开文件，返回基线与上限。
- `GET /files?path=FILE`：默认高优先级读取文件。
- `GET /files?path=FILE&priority=low`：低优先级批量读取，可排队，也可用 `X-Request-Priority: low`。
- `GET /metrics`：Prometheus 指标和 SLO 达标状态。
- `GET /stats`：JSON 形式的句柄、连接、排队、失败率和 p99。
- `GET /files/...` 与 `GET /open`：等价文件入口别名。
- `hold_ms` 和 `delay_ms` 是受控测试参数，分别用于延长句柄持有时间和模拟任务延迟。

低优先级响应会主动发送 `Connection: close`，防止批量客户端长期占用 keep-alive 连接槽；健康请求继续使用连接复用。

## 验收

单元、竞态和端到端 SLO 校验：

```bash
go test -race ./...

go run ./cmd/fdguard -listen 127.0.0.1:8080 -file-root ./data -baseline-fds 1000 &
go run ./cmd/fdbench \
  -url http://127.0.0.1:8080 \
  -path payload.txt \
  -requests 20000 \
  -concurrency 100 \
  -low-percent 85 \
  -low-hold-ms 8
```

`fdbench` 在客户端与服务端两侧检查：

- 健康请求打开失败率严格低于 `0.01%`。
- 健康请求 p99 不超过 `120ms`。
- 句柄峰值不超过基线的 `120%`。

## 关键指标

- `fdguard_fd_peak_ratio`、`fdguard_slo_fd_peak_ok`
- `fdguard_healthy_open_failure_ratio`、`fdguard_slo_healthy_open_failure_ok`
- `fdguard_healthy_request_p99_millis`、`fdguard_slo_healthy_p99_ok`
- `fdguard_admission_waiting{priority="high|low"}`
- `fdguard_low_priority_deferred_total`
- `fdguard_low_priority_http_deferred_total`

## 容器

```bash
docker build -t fdguard .
docker run --rm -p 8080:8080 -v "$PWD/data:/data:ro" fdguard -file-root /data -baseline-fds 1000
```

容器以非 root 用户运行，入口为 `fdguard`。
