# 20261212

## 日志复制管道（高水位并发确认）

纯标准库实现的日志复制管道：主节点持久化后向多个副本扇出，副本并发确认，
高水位（所有副本确认 LSN 的最小值）代表统一持久边界。

### 结构

- `replpipe/`：`hwm.py` 高水位追踪、`log.py` 帧校验持久日志、
  `replica.py` 有界队列副本、`pipeline.py` 主管道与提交去重。
- `tests/`：26 个 `unittest` 用例，覆盖确认回退、乱序重排、幂等重放、
  并发生产、损坏检测与重启恢复。
- `benchmarks/benchmark.py`：基线 vs HWM 吞吐、峰值 RSS、耗时与重复计数。
- `docs/design.md`：设计、正确性论证与实测数据。

### 运行

```bash
python3 -m unittest discover -s tests
PYTHONPATH=. python3 benchmarks/benchmark.py --records 1000000 --no-fsync
```

### 验收指标（100 万记录实测）

- 追平耗时 37.64 s（门槛 600 s），吞吐保持基线的 73.85%（门槛 60%）。
- 峰值 RSS 19.8 MB（门槛 512 MB），确认回退 0、重复提交 0、重复落盘 0。
