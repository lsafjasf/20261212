# 分层过期删除标记（Tiered Tombstone Expiration）

本项目是一个零第三方依赖的 Python 文件型键值引擎，为删除标记增加分层过期策略：长期未读数据使用短回收窗口，热点数据和删除前快照保护的队列使用最长 10 分钟的安全窗口。删除过程保持追加写、CRC 校验、崩溃恢复和快照隔离；回收通过段删除/压缩真实释放文件字节。

## SLO 对照

最终执行 `./scripts/verify.sh`（Python 3.14.4，33 个 unittest 全部通过）后，`artifacts/verification-report.json` 的八项门禁全部通过：

| 需求/门禁 | 预算 | 本次实测 |
| --- | --- | --- |
| 可见删除复活 | 0 | 40,000 次探测中，删除后与重开后均为 `0` 次复活 |
| 快照隔离 | 删除前快照可读旧值 | 200/200 热点快照读返回删除前值，当前读看到墓碑 |
| 空间回收率 | `>= 85%` | 总体 `100.0%`，冷队列 `100.0%`，热队列 `100.0%`；释放 `12,000,000 / 12,000,000` 真实文件字节 |
| 查询 p99 | `<= 120 ms` | 场景 40,000 次真实 `pread + CRC` 读：p99 `0.0055 ms`，测试台最大约 `2.97 ms` |
| 长期未读窗口 | 短窗口精确回收 | 16,000 个冷键在 60.0 s 边界全部回收，半窗口回收数为 0 |
| 热点/快照窗口 | 最多延后 10 分钟 | 4,000 个热键在 600.0 s 边界且快照释放后全部回收；360 s/599 s 回收数为 0 |
| 窗口前不回收 | 0 | 冷半窗口、热 360 s/599 s、600 s 快照仍持有期间均无提前清除 |
| 磁盘增长 | `<= +20%` | 峰值 `12,000,000 / 基线 11,120,000`，增长 `+7.91%`；2 ms 目录采样峰值同为 12,000,000 字节 |

完整机器可读结果见 `artifacts/verification-report.json`，完整运行日志见 `artifacts/verification-run.log`。

## 分层策略

策略集中在 `tombstone_tier/policy.py`，所有时间均使用整数微秒，边界比较采用包含语义（`age >= window`）：

- `COLD`：没有快照保护、且距离最近读/写活动超过空闲阈值（默认 300 s）或没有任何读历史的键；默认窗口 `60 s`。
- `HOT`：删除时存在引用该键旧 PUT 的活动快照，或最近有读热/读次数证据；默认窗口 `600 s`，并在构造时强制 `hot_window_seconds <= 600`。
- 窗口顺序校验：`0 <= cold_window <= hot_window <= 600`；负窗口、热窗口超过 10 分钟、冷窗口大于热窗口都会抛出 `ValueError`。
- 回收门禁是两个条件的逻辑与：时间到达所在层窗口，并且没有活动快照需要该删除前值。快照未释放时，即使 600 s 已到也只阻塞回收，不删除段。

确定性 SLO 场景使用 `FakeClock` 推进到 30/60、360/599/600 秒边界，因此不会真实等待 10 分钟；文件写入、`pread`、CRC、目录字节统计和 p99 计时均为真实本地文件操作。

## 存储与一致性

- `tombstone_tier/frames.py`：二进制帧为 `28 B 定长头 + key + value + 4 B CRC32`，帧总开销 32 B。测试数据使用 12 B 键和 512 B 值时，PUT 帧恰好 556 B、DELETE 帧恰好 44 B。
- `tombstone_tier/segments.py`：编号段文件 `segments/seg-XXXXXXXX.log`，支持追加写、`os.pread` 读、段大小轮转、关闭和物理删除。
- `tombstone_tier/engine.py`：恢复时按段号和偏移顺序重放有效帧；遇到截断尾或 CRC 错误即停止该段扫描，已提交帧不会丢失。索引始终指向最新 PUT/DELETE；第二次删除同一键是幂等操作，不会重复写墓碑。
- `Snapshot` 在创建时复制不可变的 `key -> RecordLocation` 视图，并固定所引用的段。快照读直接按偏移 `pread` 旧帧并校验 CRC；`with engine.snapshot() as snap:` 退出时释放 pin。
- GC 在引擎锁内执行：先计算通过时间/快照门禁的墓碑，再逐段判定帧是否可丢弃。整段全部可回收时直接 `unlink`；混合段把仍需保留的原始帧复制到新段、更新索引和墓碑位置，再删除旧段。最终以“通过门禁且当前 DELETE 所在段已不在段表”确认墓碑与索引清除。
- `tombstone_tier/scheduler.py`：`BackgroundScheduler` 守护线程按固定间隔调用 `gc_cycle()`，支持 `start/stop/tick` 和上下文管理；调度器异常不会杀死线程。

## 目录结构

- `tombstone_tier/policy.py`：分层分类、窗口校验和回收门禁。
- `tombstone_tier/clock.py`：系统时钟与整数微秒 `FakeClock`。
- `tombstone_tier/frames.py`：CRC 帧编码、解码和截断尾扫描。
- `tombstone_tier/segments.py`：段文件与段管理器。
- `tombstone_tier/metrics.py`：分位数、延迟摘要、目录字节计数和采样器。
- `tombstone_tier/engine.py`：KV、墓碑、快照注册、恢复和分层 GC。
- `tombstone_tier/scheduler.py`：后台周期回收。
- `tombstone_tier/scenario.py`：20,000 键 SLO 场景、40,000 读基准和 JSON 报告。
- `tombstone_tier/__main__.py`：`check` / `bench` 命令行入口。
- `tests/`：33 个 `unittest` 用例，覆盖策略边界、引擎语义、崩溃尾、并发、随机模型、快照、调度器、窗口和物理删除。
- `scripts/verify.sh`：编译、全量测试、SLO 场景和报告生成的一键验证入口。

## 快速使用

环境要求：Python 3.11+（开发与验收环境为 Python 3.14.4），仅使用标准库。

```bash
# 一键完整验证：编译 + 33 个测试 + 8 项 SLO + artifacts 报告
./scripts/verify.sh

# 或使用 Makefile
make verify

# 只运行测试
python3 -m unittest discover -s tests -v

# 运行 SLO 场景并写 JSON 报告
python3 -m tombstone_tier check --json-out artifacts/verification-report.json

# 快速冒烟（跳过 40k p99 基准）
python3 -m tombstone_tier check --no-p99

# 单独运行查询延迟基准
python3 -m tombstone_tier bench
```

无需设置 `PYTHONPATH`；在仓库根目录执行 `python3 -m tombstone_tier ...` 和 `python3 -m unittest discover -s tests` 即可。

## API 示例

```python
from tombstone_tier import FakeClock, TierPolicy, TombstoneEngine
from tombstone_tier.scheduler import BackgroundScheduler

clock = FakeClock(0)
policy = TierPolicy(
    cold_window_seconds=60.0,      # 长期未读队列
    hot_window_seconds=600.0,      # 热点/快照队列，硬上限 600
    idle_threshold_seconds=300.0,
)

engine = TombstoneEngine("/var/lib/tombstone-demo", clock=clock, policy=policy)
engine.put("user:42", b"payload")

snapshot = engine.snapshot()       # 删除前快照固定旧值和段文件
engine.delete("user:42")           # 快照存在时自动分类为 HOT
assert engine.get("user:42") is None
assert snapshot.get("user:42") == b"payload"
snapshot.close()

clock.advance_seconds(600)
stats = engine.gc_cycle(clock.now_us())
print(stats.purged_keys, stats.freed_bytes)

scheduler = BackgroundScheduler(engine, interval_seconds=0.05).start()
# 生产环境使用 SystemClock（默认）和真实时间；调度器周期调用 gc_cycle()
scheduler.stop()
engine.close()
```

生产部署时不要注入 `FakeClock`；`TombstoneEngine` 默认使用 `SystemClock`。若需要自定义窗口，应保证冷窗口不大于热窗口且热窗口不超过 600 秒，这与“回收最多延后 10 分钟”的验收约束一致。

## 验证证据与复现

- `artifacts/verification-run.log`：最近一次 `scripts/verify.sh` 的完整输出，包含 33 个测试名、结果、延迟行和 SLO 门禁。
- `artifacts/verification-report.json`：结构化门禁、指标和阈值。
- 场景中的 20,000 个键由 16,000 个冷键与 4,000 个热快照键组成；每键值为 512 B，键为 12 B。帧开销使初始 PUT 总量为 `20,000 × 556 = 11,120,000 B`，删除墓碑总量为 `20,000 × 44 = 880,000 B`，删除后账面为 `12,000,000 B`。
- 磁盘增长以删除前基线 `11,120,000 B` 为分母，峰值由操作后精确字节计数和每 2 ms 一次的目录采样共同确认。
- 除固定 32 个契约同名测试外，套件还包含 `test_compacted_tombstone_reclaimed_in_later_cycle` 回归测试；该用例覆盖压缩迁移墓碑位置后，下一窗口仍能正确清除索引和段文件。

## 实现边界

- 这是面向任务 SLO 的单进程文件型引擎，使用进程内 `RLock` 保护索引、追加和 GC；多进程并发访问同一数据目录不在当前范围内。
- 段文件不依赖外部数据库或第三方库；目录中的 `segments/` 是唯一数据格式，删除段文件即物理释放空间。
- 快照提供读一致性和段 pin；快照本身不复制全部值，而是通过不可变 `RecordLocation` 直接读取仍受 pin 保护的 CRC 帧。
- 若运行中出现外部写入的截断尾部，恢复会保留尾部之前的完整帧；CRC 失败的后缀不会被当作已提交记录。
