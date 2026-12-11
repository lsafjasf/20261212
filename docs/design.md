# 跨租户认证域迁移设计

## 目标与边界

连接路由层在多租户认证域之间迁移在线会话时，必须满足：

- 身份串用为零：租户 A 的令牌、会话键或主体不能命中租户 B 的路由记录。
- 会话跳域为零：客户端显式声明的域名必须等于该会话当前绑定；只有迁移协调器可执行
  `source -> target` 的一次性前向重绑。
- 新会话切换在 15 秒内生效；100 万活跃会话在 10 分钟内完成重绑。
- 认证热路径 p99 增量不超过 20 ms；额外连接池内存不超过 256 MiB。

本仓库实现的是数据面参考服务和控制面状态机。生产部署时，计划快照需要由控制面复制到
所有路由节点；会话绑定存储在共享的低延迟目录中，或按租户固定到同一组节点。

## 组件

```text
Client
  |
  v
Edge (TLS/SNI -> tenant_id, X-Tenant-ID)
  |
  v
Router
  |- TokenCodec       HMAC + tenant/principal/session claims
  |- SessionRegistry  sharded, fixed-size bindings
  |- PlanManager      staged -> cutover -> drained, monotonic epoch
  `- Migrator         bounded worker fan-out over registry shards
```

### 身份与令牌

认证令牌格式为 `v1.<payload>.<hmac>`。payload 包含 `tenant_id`、`principal_id`、
`session_id`、`iat`、`exp`。路由前依次校验：

1. HMAC 签名、版本、有效期和字段长度。
2. 令牌租户与监听器/SNI 选出的租户完全一致。
3. 会话键与主体指纹和已有绑定一致。
4. 客户端声明的认证域与绑定域一致。

会话键是 `SHA-256("session-key-v1", tenant, session)` 的 128 位截断值。即使两个租户
使用相同的原始 session id，二者也会落在不同键上；主体指纹仍会二次校验，避免键碰撞
造成身份串用。

### 绑定记录

```go
type sessionBinding struct {
    tenantTag    [16]byte
    principalTag [16]byte
    expiresAt    int64
    epoch        uint64
    domain       uint32
}
```

记录大小为定长 56 字节，不含字符串和指针。注册表使用 256 个分片，每个分片独立
`RWMutex`。热路径只做一次签名校验、一次会话摘要、一次分片查表。

### 迁移状态机

```text
staged --commit--> cutover --complete--> drained
   `----abort-----> aborted
   |                  |
   | new -> source     | new -> target
   | old pinned        | old pinned until rehome
   |                  `-> rehome source -> target, epoch E
```

- `staged`：目标域已完成准备，新会话仍进入源域。
- `aborted`：仅在 `staged` 允许；保持源域准入，不产生任何会话重绑。
- `commit`：在租户写锁内递增 epoch 并切换到目标域，时间复杂度 O(1)。
- `cutover`：新会话进入目标域；已有源域会话保持原域，等待后台重绑。
- `complete`：重绑后扫描源域计数，必须为零才能进入 `drained`。

每次新迁移的 `source` 必须是该租户当前准入域。完成迁移后再次迁移时，epoch 继续递增，
不存在同一计划内的目标域回退路径。

## 并发正确性

新会话绑定发生在 `PlanManager` 的读锁内：

1. 读取当前阶段与准入域。
2. 在注册表分片内执行 `BindIfAbsent`。
3. 释放计划读锁。

`commit` 需要计划写锁，因此不能插入到“选择源域”与“写入源域绑定”之间。提交返回后，
所有新绑定必然使用目标域。已有绑定不受提交影响，仍固定在其原始域，直到协调器以
`domain == source && epoch < targetEpoch` 为前置条件执行一次 CAS 重绑。

`complete` 先统计源域绑定，再取得计划写锁进入 `drained`；提交后不会再有新源域绑定，
因此该检查没有“边查边新建”的窗口。

## SLO 映射

### 15 秒切换

提交只更新内存中的阶段、epoch 和一个时间戳，实测微秒级。15 秒预算留给控制面向所有
路由节点分发计划快照。节点收到快照后本地原子替换，不扫描会话表，因此切换时间与活跃
会话数无关。

### 100 万会话 / 10 分钟

默认 64 个 worker 均匀消费注册表分片。重绑只访问进程内 map，不调用外部认证服务。
实测 100 万条记录约 35 ms，远低于 600 秒预算；目标下限约为 1,667 会话/秒。

### p99 增量

热路径新增一次 HMAC-SHA256、一次会话摘要和一次 map 查询，无网络往返、无全局锁。
当前基准约为 2.2 µs/op，低于 20 ms 增量预算三个数量级。`/metrics` 输出路由延迟直方图。

### 内存

- 绑定记录 56 字节，100 万条实测常驻路由状态约 159 MiB，低于 256 MiB。
- 迁移不创建每会话连接，只使用固定 worker 池；额外连接池为
  `O(workers × domains)`，不随活跃会话数增长。
- 默认 256 分片、64 worker 的锁与 worker 开销为常量级。
- 后台清扫器每 5 分钟删除过期绑定，避免高 churn 场景下 map 无界增长。

## 安全与失败处理

- 管理接口使用独立 Bearer token，不能从租户令牌推导。
- 迁移只能从当前准入域开始，且只能前向重绑；客户端不能调用重绑接口。
- 部分节点未收到计划快照时，会继续按旧计划路由；控制面必须以 epoch 拒绝旧快照，
  并在 15 秒预算内完成重试/告警。
- 进程重启会丢失内存绑定。生产接入共享会话目录时，重启后必须按 `(tenant, session)`
  恢复同一绑定，否则应要求重新认证，不能静默选择另一个域。
- 正式环境应把 HMAC 密钥接入密钥管理服务，并定期轮换；轮换期间使用双密钥校验。

## 明确不包含

- 认证供应商的具体 OIDC/SAML 实现。
- 跨节点计划复制的具体消息总线。
- 持久化会话目录的数据库 schema。

这些属于部署集成层；核心不变量、状态机和容量特性已在本仓库实现并可测试。
