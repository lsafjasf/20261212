# 分布式信号量共享租约视图迁移

本仓库实现一套可执行的两集群分布式信号量迁移协议。源集群与目标集群不各自
维护租约副本，而是共享同一个线性化租约视图；切换只发布路由代际和栅栏，
已授予租约与排队等待者不会因为迁移被复制或重新签发。

## 目标与保证

- **重复持有为零**：`lease_id`、`request_id`、`waiter_id` 三重去重；只有
  当前活动集群、当前路由代际和当前栅栏令牌能提交 grant。
- **提前/重复释放为零**：release 必须有匹配的活动 grant，且租约 ID、持有者
  和许可数完全一致；重复 release 被拒绝且不产生释放事件。
- **已授予许可不双发**：冻结与切换是共享视图上的原子事务。冻结前已提交的
  grant 保留，冻结后只能入队；目标集群接管后从同一视图继续。
- **切换不超过 8 秒**：切换本身只做一次路由 CAS；10 万等待者恢复为线性
  扫描/句柄装载，基准实测远低于门槛。
- **10 万等待者 2 分钟内恢复**：等待队列保存在共享视图中，目标集群按
  FIFO 批量泵送，无需全量回放业务状态。
- **新请求最多排队 3 秒**：冻结窗口内 `enqueue` 仍可提交，只暂停 grant；
  基准对切换期 200 个新请求做延迟统计。

## 结构

- `distributed_semaphore/lease_view.py`：共享租约视图、FIFO 队列、原子
  freeze/switch/abort、幂等 release 与状态快照。
- `distributed_semaphore/coordinator.py`：源/目标协调集群、迁移计划与
  栅栏切换状态机。
- `distributed_semaphore/audit.py`：独立事件审计，重放 grant/release 并
  检测重复持有、提前释放、容量越界。
- `tests/`：容量、幂等、跨代释放、冻结、回滚、集群崩溃与审计测试。
- `benchmark.py`：12 轮并发迁移压力测试和 10 万等待者切换基准。
- `DESIGN.md`：协议证明、SLO 分解、生产映射与故障处理。

## 使用

```python
from distributed_semaphore import (
    ClusterCoordinator,
    SharedLeaseView,
    StateMigrator,
)

view = SharedLeaseView(1024, initial_cluster="a")
source = ClusterCoordinator("a", view)
target = ClusterCoordinator("b", view)

source.enqueue("worker-1", request_id="job-1")
plan = StateMigrator(source, target).migrate()

grant = target.pump(limit=1)[0]
target.release(grant.lease_id, holder="worker-1")
```

`StateMigrator` 是一次有向迁移。需要 A↔B 往返时，为每轮用当前活动集群
创建新的 `StateMigrator`。

## 验证

```bash
python3 -m unittest discover -s tests -v
python3 benchmark.py
make verify
```

快速规模检查：

```bash
python3 benchmark.py --skip-stress --waiters 1000 --capacity 128 \
  --new-requests 20 --output artifacts/smoke-scale.json
```

基准默认写入 `artifacts/benchmark.json`，任一硬门槛失败时退出码非 0。
基准为单进程协议内核：共享视图用事务锁模拟共识线性化，延迟不包含真实
网络 RTT、共识复制和客户端重试；生产部署应把视图事务映射到 etcd/Raft
等带 CAS 与租约的存储，并在目标环境复测相同 SLO。
