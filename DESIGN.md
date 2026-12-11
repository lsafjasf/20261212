# 共享租约视图迁移设计

## 1. 方案结论

采用 **单一共享租约视图 + 活动集群路由 + 单调栅栏 + 幂等租约标识**。

两套协调集群不是两个独立账本，而是同一共识域上的两个计算入口。源集群和
目标集群都只能通过共享视图提交 grant、release、enqueue 和切换事务。
迁移不复制“已授予许可”；它只做三件事：

1. 预加载等待者句柄和目标侧投影；
2. 原子冻结源集群的新 grant；
3. 发布目标代际，由目标集群从同一视图继续泵送队列。

参考实现位于 `distributed_semaphore/`。生产部署必须将
`SharedLeaseView` 的事务锁替换为 etcd、Raft 或等效线性一致存储的
compare-and-swap 事务；“两个协调集群共享同一租约视图”不能退化为双写。

## 2. 数据模型

```text
WaiterHandle {
  waiter_id            全局唯一，排队者身份
  request_id           业务请求幂等键
  holder               租约持有者
  permits              许可数
  admitted_generation  入队时路由代际
  origin_cluster       接收请求的集群
}

Grant {
  lease_id             全局唯一租约
  request_id           与 waiter 一一对应
  waiter_id            授予对象
  holder / permits     所有权与数量
  generation           授予时的路由代际
  fence_token          授予时的栅栏
  cluster_id           提交 grant 的活动集群
}

Route {
  generation           单调递增路由代际
  fence_token          每次 fence/switch 单调递增
  active_cluster       唯一可提交 grant 的集群
  frozen               是否处于切换冻结窗
  cutover_id           当前迁移尝试
}
```

`LeaseViewSnapshot` 包含当前队列、活动 grant、容量、代际、栅栏和状态摘要。
快照用于目标侧预加载；切换正确性并不依赖“复制快照”，因为目标继续读取
同一权威视图。

## 3. 安全不变量

### 3.1 已授予许可不会双发

所有 grant 都在共享视图的同一线性化事务内完成：

1. 校验 `cluster_id == active_cluster`；
2. 校验调用者携带的 `generation` 等于当前代际；
3. 校验 `fence_token`（泵送路径）；
4. 校验 `used_permits + permits <= capacity`；
5. 写入 grant、更新 `request_id` 状态、增加容量计数并追加事件。

`freeze` 与 grant 共用同一事务锁。因此只有两类结果：

- grant 在 freeze 之前提交，属于切换前已授予集合；
- freeze 之后 grant 被拒绝，请求只能 enqueue，不能获得许可。

切换后源集群携带的代际永久落后，`pump`/`acquire` 会得到
`StaleFenceError`。即使客户端重试，`request_id` 的幂等状态也会返回原
waiter 或原 grant，不会创建第二个许可。

### 3.2 重复持有为零

健康路径要求 `lease_id`、`request_id`、`waiter_id` 均唯一。独立审计器
重放事件，并按三个键分别检查活动集合；任一键在未 release 前再次 grant，
都记为 duplicate hold。目标集群恢复时只装载队列投影，不重新分配已有
grant。

### 3.3 提前/重复释放为零

release 是租约作用域操作，不需要携带当前路由代际。这是刻意设计：源集群
授予的租约必须能在切换后由目标入口释放。合法 release 必须同时满足：

- `lease_id` 存在且仍活动；
- 可选 holder 与 grant 的 holder 一致；
- 释放许可数等于原 grant 的许可数。

不存在匹配 grant 的 release 被拒绝、不改变状态、不产生 release 事件；
同一租约第二次 release 也只增加诊断计数。审计器只接受“有 grant 的
release”，因此提前释放违规恒为零。

## 4. 迁移状态机

```text
ACTIVE_SOURCE
  -> PREPARING     生成共享状态快照，目标装载 waiter 句柄
  -> FROZEN        原子停止源 grant；enqueue 仍开放
  -> SWITCHING     共享视图 CAS 发布 target generation/fence
  -> TARGET_ACTIVE 目标从同一视图继续泵送

FROZEN -> ABORTED  CAS 回到源集群并递增代际/栅栏
```

### 4.1 Prepare

- 在共享锁内取得队列、活动 grant 和状态 checksum；
- 目标集群建立 `waiter_id -> WaiterHandle` 投影；
- 源集群保持活动，可继续 grant 和 enqueue。

准备阶段不阻塞在线写路径。如果等待者很多，快照是 O(n)，但发生在冻结窗
之外，不占用 3 秒 admission 预算。

### 4.2 Freeze

- 事务内设置 `frozen=true`、`cutover_id`，并递增 `fence_token`；
- 此后新请求可以 `enqueue`，返回 queued admission；
- 源集群的 grant/pump 在冻结期间被拒绝；
- 已经持有事务锁的 grant 在 freeze 前完成，状态一致。

### 4.3 Switch

- 校验 `cutover_id` 与切前栅栏；
- 事务内设置 `active_cluster=target`，`generation += 1`，
  `fence_token += 1`，解除 frozen；
- 这是唯一对外切流点，时间复杂度 O(1)。

目标集群随即恢复当前队列和活动 grant 投影，并按 FIFO 批量授予等待者。
切换期间进入队列的新 waiter 与预加载 waiter 走同一路径，不需要额外迁移。

### 4.4 Abort

在 switch 前失败时，源集群仍为 active。abort 事务递增代际和栅栏并解除
冻结，源集群刷新本地路由后继续服务。旧代际的并发操作被栅栏拒绝，不会
在回滚瞬间误发许可。

## 5. 恢复与吞吐

目标集群的队列是共享视图的投影，不包含独立容量计算。泵送时：

- 严格 FIFO，队首大许可请求不能跳过小许可请求；
- 每次 grant 都重新检查共享容量；
- 被取消 waiter 惰性跳过，不授予；
- 每个 waiter 只能从 `QUEUED` 迁移到 `GRANTED` 一次。

10 万等待者场景中，目标侧恢复包含两次线性遍历：

1. prepare 时装载快照队列；
2. switch 后合并冻结窗内新增 waiter，并校准活动 grant。

参考基准中 prepare 约百毫秒级，切换 O(1)，目标恢复约二十毫秒级，排空
10 万 waiter 约半秒，显著低于 8 秒切换和 2 分钟恢复门槛。

## 6. SLO 预算

| 目标 | 机制 | 基准门槛 |
| --- | --- | --- |
| 切换 ≤ 8 秒 | 预加载在冻结窗外，switch 只提交路由 CAS | `switch_to_ready <= 8000 ms` |
| 10 万等待者恢复 ≤ 2 分钟 | 共享队列线性投影 + FIFO 批量泵送 | `target_recovery <= 120000 ms` |
| 新请求排队 ≤ 3 秒 | 冻结窗只禁止 grant，不禁止 enqueue | 切换期 admission `max <= 3000 ms` |
| 双发/重复持有 = 0 | 代际/栅栏校验 + 三重幂等键 | `duplicate_holds == 0` |
| 提前/重复释放 = 0 | 必须匹配活动 grant | `early_releases == 0` |

基准是协议内核基准，不含真实共识复制与网络 RTT。生产验收应在目标拓扑中
重新测量，并把共识提交、watch 传播、网关重试计入同一 SLO。

## 7. 故障处理

- **冻结后源集群崩溃**：视图未发布新路由，fence 仍阻止 grant；控制面可
  abort 后恢复源，或由目标执行切前恢复协议。参考实现选择显式 abort。
- **切换后源集群崩溃**：目标已是唯一活动集群，共享视图和 grant 不受影响。
- **切换后目标崩溃**：不能把路由旧代际直接回写；应发布更高的新代际，
  先恢复目标投影，再由新代际重新仲裁。
- **客户端持有旧路由**：grant 操作收到 `StaleFenceError` 后刷新路由重试；
  release 仍按 lease id 被接受。
- **重复请求**：相同 `request_id` 返回原 waiter/grant；不要为同一逻辑
  请求生成新的幂等键。
- **旧集群恢复**：旧代际永远不能重新 grant；它只能作为 release 入口或
  被重新注册为更高代际的新目标。

## 8. 生产映射与边界

生产实现建议：

- 共享视图放在单一 Raft/etcd 共识组，两个协调集群只是无状态客户端；
- `freeze/switch` 使用事务 CAS，leader 租约只用于避免重复迁移尝试，不能
  替代视图栅栏；
- grant/release 事件写入有序日志，审计器独立消费；
- waiter 句柄使用稳定 ID，目标恢复不应重建业务请求；
- 路由 watch、网关重试和 release 网关共用同一 `lease_id` 语义；
- 定期对账 `used_permits`、活动 grant 和审计重放结果。

本仓库不声称两套互不通信的集群可以安全双活。共享租约视图意味着两套集群
必须能访问同一线性一致共识域；网络分区时，没有 quorum 的一侧不能 grant。
