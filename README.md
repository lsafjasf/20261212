# LSM 后台合并工作代际接管

本仓库实现了一个可执行的 LSM 后台合并工作器接管模型：每个压缩任务产生确定性、内容寻址的不可变 SST；旧代际被 `SIGKILL` 后，新代际通过内核锁、持久化围栏、原子改名和可重放提交日志接管积压，不会留下同一任务的第二份有效产物。

## 验收结果

最近一次 `make verify`（100 次真实强杀）：

| 指标 | 实测 | 门禁 |
| --- | ---: | ---: |
| 连续 `SIGKILL` | 100 | 100 |
| 重复有效产物 | 0 | 0 |
| 孤儿 / 损坏 / 缺失产物 | 0 / 0 / 0 | 0 / 0 / 0 |
| 最大恢复时间 | 11.368 ms | <= 20 s |
| 恢复 P95 | 8.945 ms | - |
| 积压下降速度（接管 / 正常） | 137.53 / 102.12 tasks/s | - |
| 积压下降比例 | 1.347 | >= 0.80 |
| 写吞吐（接管 / 基线） | 275.34 / 165.09 writes/s | - |
| 写吞吐比例 | 1.668 | >= 0.70 |
| 已确认写 / 丢失 | 6994 / 0 | 全部可恢复 |
| 恢复序号 / 最后确认序号 | 6994 / 6994 | 相等或覆盖 |
| 接管任务完成 / 剩余积压 | 3000 / 0 | 3000 / 0 |

完整结果见 [`artifacts/verification.json`](artifacts/verification.json) 和 [`artifacts/verification.md`](artifacts/verification.md)。

## 快速验证

```sh
make test
make race
make vet
make verify
```

`make verify` 会构建工作器和验收器，依次运行正常模式与接管模式。接管模式启动真实子进程，每代完成至少 24 个积压任务后发送 `SIGKILL`，共 100 代，最后由第 101 代排空剩余积压。

也可以运行较小规模：

```sh
make build
./bin/lsmverify -kills=5 -baseline-tasks=100 -chaos-tasks=500 \
  -root=/tmp/lsm-takeover-smoke \
  -json-out=/tmp/lsm-takeover-smoke.json \
  -markdown-out=/tmp/lsm-takeover-smoke.md
```

## 核心协议

### 1. 代际互斥与围栏

- `worker.lock` 使用 `flock(LOCK_EX|LOCK_NB)` 保证同一数据目录只有一个活工作器。进程被强杀时内核自动释放锁，因此新代际无需等待 15 秒租约自然过期。
- `fence.json` 保存当前 `generation`、`worker_id` 和 `pid`。每次发布都在 `fence.lock` 内重新读取围栏；代际不匹配时拒绝落地。
- 新代际在取得工作器锁后清理旧代际暂存目录，避免留下半成品。

### 2. 确定性产物与原子发布

每个任务输出固定 148 字节表：

```text
magic(4) version(4) taskLen(2) reserved(2) count(4) valueLen(4)
key(24) value(100) crc32(4)
```

表内容只依赖任务 ID，不包含代际、时间戳或 PID。最终文件名是：

```text
<task-id>__<sha256(table)>.sst
```

因此同一任务被任意代际重做时都会命中同一个最终路径，不可能生成第二份有效 SST。发布顺序为：

1. 写入 `staging/gen-xxxx/<task>.part`；
2. 在围栏锁内再次确认代际；
3. `rename` 到确定性的最终路径；
4. 追加 `commits.log` 并更新内存提交表。

若进程在第 3 步后、第 4 步前被杀，下一代会生成完全相同的字节并覆盖同一路径，再补写一条提交记录。

### 3. 提交日志恢复

`commits.log` 采用 JSONL。启动时修复尾部：

- 最后一行完整但缺换行：补回换行；
- 最后一行是撕裂写入：截断到上一个换行。

这保证下一次 `O_APPEND` 不会把新记录接到残行后面。提交记录按任务去重，正常排空后必须满足：

```text
输出文件数 = 提交记录数 = 积压任务数
```

### 4. 已确认写不回退

`internal/wal` 使用长度 + CRC32C 分帧。确认写采用组提交：一批帧先连续追加，再执行一次 `Sync`，只有同步成功的批次才返回确认。WAL 重放忽略撕裂尾，拒绝完整帧内的 CRC 损坏。验收器在强杀结束后重放 WAL，并要求：

```text
recovered_seq >= last_acked_seq
acked_lost == 0
```

合并产物和提交日志按“确定性重放”恢复；即使系统掉电丢失尚未落盘的合并文件，下一代会用相同任务 ID 重建同一输出。

## 目录

- `internal/takeover/table.go`：确定性表编码、摘要和内容寻址文件名。
- `internal/takeover/merge.go`：按最大序列号合并段，墓碑屏蔽旧值。
- `internal/takeover/fence.go`：工作器锁、围栏锁和原子元数据替换。
- `internal/takeover/journal.go`：JSONL 提交日志、尾部修复和去重读取。
- `internal/takeover/worker.go`：暂存写入、围栏发布、修复和积压排空。
- `internal/wal/wal.go`：确认写 WAL、CRC 校验和撕裂尾重放。
- `internal/verify/`：真实子进程强杀、恢复计时、产物审计和报告生成。
- `cmd/lsm-takeover/`：单个工作代际命令。
- `cmd/lsmverify/`：验收入口。

详细崩溃矩阵和设计边界见 [`DESIGN.md`](DESIGN.md)。
