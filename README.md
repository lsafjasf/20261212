# 20261212

Repository initialized for 20261212.

## LSM 清单：双版本原子可见

`lsm/` 实现了一个带双版本原子可见语义的 LSM MANIFEST：

- **双版本原子可见**：`VersionSet.commit()` 先把 `VersionEdit` 追加并
  fsync 到 MANIFEST，再在锁内一次性切换不可变 `Version` 指针；任一快照
  只能看到完整旧版或完整新版，文件的增/删在任一快照中恰好出现一次。
- **零错版本读取**：每个 SST 头部写入文件号，`SSTReader` 打开时校验
  与版本期望的文件号一致，不一致即抛 `WrongVersionError`。
- **零已删文件复活**：恢复时重放 MANIFEST 后，删除所有未被版本引用的
  SST 与 `*.tmp` 残留；文件仅在无任何存活版本/快照引用时才被 GC 物理
  删除（引用计数）。
- **原子轮换**：MANIFEST 过大时先写快照清单再经 `CURRENT.tmp` rename
  原子切换，崩溃任一时刻都可恢复。

### 运行验证

```sh
python3 -m unittest discover -s tests -v
```

覆盖的验收门槛（`tests/test_perf.py`）：

| 指标 | 预算 | 实测（本机） |
| --- | --- | --- |
| 恢复时间 | ≤ 15 s | ~0.003 s |
| 临时空间占比 | ≤ 15% | ~1% |
| 查询 p99 | ≤ 100 ms | ~0.008 ms |

正确性用例（`tests/test_manifest.py`）覆盖：并发快照下编辑恰好可见
一次、跨压缩的快照隔离零错读、错版本文件读取拒绝、已删文件恢复后
不复活、未提交孤儿 SST 清理、快照钉住期间文件不被 GC。
