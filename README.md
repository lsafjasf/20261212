# 20261212

Repository initialized for 20261212.

## 快照登记表 (snapshot_registry.py)

带数量与保留时长预算的快照登记表,长读与后台清理共享受限 IO 资源。

### 预算与资源

- **数量预算** `max_snapshots` 与**保留时长预算** `retention_seconds`(可按注册覆盖)。
- **内存上限 256 MB**(`MEMORY_BUDGET_BYTES`):注册载荷总量永不超限。
- **共享资源池** `io_permits`:长读 `read()` 与后台清理的删除 IO 共用同一信号量。
- **短暂排队**:预算耗尽时 `register()` 在 `register_queue_timeout_seconds` 内排队等待,超时抛 `RegistryFull`。

### SLO 保证

- **读取错误为零**:读操作先钉住(pins)条目再取共享许可,清理遇到被钉条目会延迟重试,进行中的长读一定成功。
- **过期残留为零**:后台清理线程按 `cleanup_interval_seconds` 扫描过期堆,清除全部过期登记。
- **清理收敛 ≤ 5 分钟**:`convergence_bound_seconds()`(2 倍清理间隔,默认 2 秒)远低于 300 秒 SLA。

### 运行测试

```bash
python3 -m unittest test_snapshot_registry -v
```
