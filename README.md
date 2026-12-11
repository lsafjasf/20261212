# Auth Domain Migration Router

面向多租户认证域的连接路由参考实现。在线会话在旧认证域与新认证域之间迁移时，
租户、主体、会话三者保持绑定，客户端无法引脚到其他租户或未计划的目标域。

## 核心保证

- 租户身份来自监听器/SNI，并由 HMAC 签名令牌再次确认；跨租户令牌直接拒绝。
- 会话键为 `SHA-256(tenant, session)` 的 128 位截断摘要，绑定记录只保存定长指纹。
- 同一会话的主体不可变化；显式声明的认证域与会话绑定不一致时返回 `409`。
- 迁移提交在租户计划锁内原子切换新会话准入，已有会话由协调器一次性前向重绑。
- 旧域未清零时不能完成迁移；计划 epoch 单调递增，不能在同一计划内回退。

## 快速开始

```bash
export AUTHROUTE_SIGNING_KEY='0123456789abcdef0123456789abcdef'
export AUTHROUTE_ADMIN_TOKEN='admin-token-0123456789'
go run ./cmd/authroute
```

生成开发令牌并路由：

```bash
TOKEN=$(go run ./cmd/token -tenant tenant-a -principal alice -session session-1)
curl -sS -X POST http://127.0.0.1:8080/v1/route \
  -H 'Content-Type: application/json' \
  -H 'X-Tenant-ID: tenant-a' \
  -d "{\"token\":\"$TOKEN\"}"
```

启动、提交、迁移并完成一次域名迁移：

```bash
ADMIN='Authorization: Bearer admin-token-0123456789'
curl -sS -X POST http://127.0.0.1:8080/admin/migrations \
  -H "$ADMIN" -H 'Content-Type: application/json' \
  -d '{"tenant_id":"tenant-a","source_domain":"auth-old.example","target_domain":"auth-new.example"}'
curl -sS -X POST http://127.0.0.1:8080/admin/migrations/tenant-a/commit -H "$ADMIN"
curl -sS -X POST http://127.0.0.1:8080/admin/migrations/tenant-a/migrate \
  -H "$ADMIN" -H 'Content-Type: application/json' -d '{"workers":64}'
curl -sS -X POST http://127.0.0.1:8080/admin/migrations/tenant-a/complete -H "$ADMIN"
```

## 接口

- `POST /v1/route`：路由一个已认证会话，租户由 `X-Tenant-ID` 头给出。
- `POST /admin/migrations`：创建 `staged` 计划。
- `POST /admin/migrations/{tenant}/commit`：原子切换到 `cutover`。
- `POST /admin/migrations/{tenant}/abort`：仅取消尚未提交的 `staged` 计划。
- `POST /admin/migrations/{tenant}/migrate`：批量重绑旧域会话。
- `POST /admin/migrations/{tenant}/complete`：确认旧域清零并进入 `drained`。
- `GET /admin/migrations/{tenant}`、`GET /metrics`、`GET /healthz`。

## 验证

```bash
go test ./...
go test -race ./internal/routing ./internal/server
go test ./internal/routing -run '^$' -bench BenchmarkRouteExistingSession -benchmem
```

容量测试会创建 100 万会话并检查迁移时限与内存预算。实测环境为 Go 1.27 / amd64：

| 指标 | 实测 |
| --- | --- |
| 100 万会话路由状态 | 约 159 MiB |
| 100 万会话批量迁移 | 约 35 ms |
| 原子提交 | 微秒级，远低于 15 s |
| 已有会话路由 | 约 2.2 µs/op |

详细状态机、边界条件和上线步骤见 [docs/design.md](docs/design.md) 与
[docs/runbook.md](docs/runbook.md)。
