# 多租户独立业务空间 —— 可运行最小原型

本原型用纯 Python（无第三方依赖）验证 `../DESIGN.md` 中可在单机语义层面证明的设计点，
不模拟真实磁盘 IO、线程池与网络广播，因此 S3/S4/S5/S6 的**数值预算**以设计文档的预算表为准，
原型验证的是其**机制与语义**。

## 覆盖的设计点

| 设计文档 SLO | 原型验证内容 | 对应测试 |
| --- | --- | --- |
| S1 零串键 | 区间互不相交；Router 越界写拒绝；SST 边界断言 fail-closed，失败产物不挂载 | `test_s1_*` |
| S2 零跨读 | 读文件集合按 keyspace 物理隔离；越界读 fail-closed；scan 结果集互不可见 | `test_s2_*` |
| S3 ≤ 5 s 切换 | 开通仅元数据快路径并实测耗时；幂等 requestId；未收敛返回 NOT_READY；存量租户零中断 | `test_s3_*` |
| S4 百万键初始化 | 16 分片 bulk ingest + Manifest 单事务挂载；挂载后全量可读；崩溃恢复无半挂载 | `test_s4_*`、`test_rebuild_after_crash` |
| 恢复/回滚 | epoch fencing、drop 后旧路由失效、Manifest 重放重建 | `test_epoch_fencing_after_drop`、`test_rebuild_after_crash` |

## 目录

```
prototype/
├── lsm_keyspace/
│   ├── range_allocator.py   # 2^48 对齐、互不相交的键区间分配（含 free-list 复用）
│   ├── manifest.py          # 元数据追加日志、原子提交、崩溃重放
│   ├── engine.py            # 开通/路由/读写/ingest/恢复，SST 归属与边界断言
│   └── errors.py            # 与设计文档一致的错误码
└── tests/
    └── test_keyspace_semantics.py
```

## 运行

```bash
cd prototype
python3 tests/test_keyspace_semantics.py
```

预期输出 9 项 `PASS`，并打印百万键 16 分片挂载的原型环境耗时（仅机制演示，
生产 12 分钟预算见 `DESIGN.md` 6.2）。

## 原型简化说明

- SST 用有序 dict 表示，省略 block/Bloom/CRC，但保留归属 keyspace 与 `[smallest, largest]` 边界元数据。
- WAL、磁盘 fsync、路由网络广播用内存调用模拟；Manifest 提交与恢复的事务语义完整保留。
- 未模拟 compaction、Block Cache 与 IO 令牌桶，这些属于 S5/S6 的工程预算项，见设计文档第 7、8 节。
