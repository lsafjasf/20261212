"""Keyspace 引擎原型：开通、路由、读写、bulk ingest 与恢复。

存储模型刻意简化但保留关键隔离结构：
- 每个 keyspace 独立 memtable（dict）与独立 SST 文件集合；
- 每个 SST 记录归属 keyspace 与 [smallest, largest] 边界，挂载前强制断言；
- 读请求只能触达本 keyspace 的文件集合，物理上无法拼接其他空间。
"""

import time
from dataclasses import dataclass

from .errors import (
    BoundaryAssertionFailed,
    EpochStale,
    KeyOutOfRange,
    KeyspaceNotFound,
    KeyspaceNotReady,
)
from .manifest import ACTIVE, DROPPED, DROPPING, Manifest, KeyspaceMeta
from .range_allocator import KeyRange, RangeAllocator


@dataclass(frozen=True)
class SSTFile:
    name: str
    keyspace_id: int
    smallest: int
    largest: int
    records: dict[int, bytes]

    def belongs_to(self, key_range: KeyRange) -> bool:
        return (
            key_range.contains(self.smallest)
            and key_range.contains(self.largest)
        )


class _KeyspaceRuntime:
    """单个 keyspace 的私有资源（惰性创建）。"""

    def __init__(self, meta: KeyspaceMeta) -> None:
        self.meta = meta
        self.memtable: dict[int, bytes] = {}
        self.ssts: list[SSTFile] = []


class KeyspaceEngine:
    def __init__(self) -> None:
        self.manifest = Manifest()
        self.allocator = RangeAllocator()
        self._runtimes: dict[int, _KeyspaceRuntime] = {}
        # 模拟 SST 落盘：文件名 -> SSTFile，崩溃后不丢失（内存磁盘）
        self._disk: dict[str, SSTFile] = {}
        # 前端节点本地路由表：keyspace_id -> (epoch, KeyRange)，模拟 RCU 缓存
        self.local_route: dict[int, tuple[int, KeyRange]] = {}

    # ---------- 开通与切换（S3） ----------

    def create_keyspace(self, keyspace_id: int, request_id: str) -> float:
        """在线开通，返回关键路径耗时（秒）。重复 requestId 幂等。"""
        existing = self.manifest.get(keyspace_id)
        if existing is not None:
            return 0.0
        start = time.perf_counter()
        key_range = self.allocator.allocate(keyspace_id)
        meta = KeyspaceMeta(keyspace_id, epoch=1, state=ACTIVE, key_range=key_range)
        self.manifest.append_create(meta)  # 唯一关键路径持久化点
        self.local_route[keyspace_id] = (meta.epoch, key_range)  # 路由收敛
        # 注意：memtable/SST 资源不在此创建，延迟到首个写请求
        return time.perf_counter() - start

    def _runtime(self, keyspace_id: int, epoch: int) -> _KeyspaceRuntime:
        routed = self.local_route.get(keyspace_id)
        if routed is None:
            raise KeyspaceNotReady(f"ks={keyspace_id} 路由未收敛")
        routed_epoch, _ = routed
        if routed_epoch != epoch:
            raise EpochStale(f"ks={keyspace_id} 请求 epoch={epoch} 已过期")
        runtime = self._runtimes.get(keyspace_id)
        if runtime is None:  # 惰性初始化
            meta = self.manifest.get(keyspace_id)
            if meta is None or meta.state in (DROPPING, DROPPED):
                raise KeyspaceNotFound(f"ks={keyspace_id} 不可用")
            runtime = _KeyspaceRuntime(meta)
            self._runtimes[keyspace_id] = runtime
        return runtime

    # ---------- 写路径（S1 三道防线中的前两道） ----------

    def put(self, keyspace_id: int, epoch: int, key: int, value: bytes) -> None:
        runtime = self._runtime(keyspace_id, epoch)
        key_range = runtime.meta.key_range
        if not key_range.contains(key):  # 防线 1：Router 越界校验
            raise KeyOutOfRange(
                f"key={key} 越出 ks={keyspace_id} 区间 "
                f"[{key_range.start}, {key_range.end})"
            )
        runtime.memtable[key] = value  # 防线 2 在 flush 时复用同一 contains 校验

    # ---------- Bulk ingest（S4） ----------

    def bulk_ingest(
        self, keyspace_id: int, epoch: int, records: dict[int, bytes]
    ) -> str:
        """离线构表 + 边界断言 + Manifest 单事务原子挂载。"""
        runtime = self._runtime(keyspace_id, epoch)
        key_range = runtime.meta.key_range
        ordered = dict(sorted(records.items()))
        smallest, largest = next(iter(ordered)), next(reversed(ordered))
        sst = SSTFile(
            name=f"ks{keyspace_id}_{len(runtime.ssts)}.sst",
            keyspace_id=keyspace_id,
            smallest=smallest,
            largest=largest,
            records=ordered,
        )
        if not sst.belongs_to(key_range):  # 防线 3：SST 边界断言，fail-closed
            raise BoundaryAssertionFailed(
                f"{sst.name} 边界 [{smallest}, {largest}] 越界，产物作废"
            )
        self.manifest.append_files(keyspace_id, epoch, [sst.name])  # 原子提交
        self._disk[sst.name] = sst
        runtime.ssts.append(sst)
        return sst.name

    # ---------- 读路径（S2：物理隔离） ----------

    def get(self, keyspace_id: int, epoch: int, key: int) -> bytes | None:
        runtime = self._runtime(keyspace_id, epoch)
        if not runtime.meta.key_range.contains(key):
            raise KeyOutOfRange(f"key={key} 不属于 ks={keyspace_id}")
        if key in runtime.memtable:  # 最新值优先
            return runtime.memtable[key]
        for sst in reversed(runtime.ssts):  # 仅遍历本 keyspace 的文件集合
            if sst.smallest <= key <= sst.largest:
                return sst.records.get(key)
        return None

    def scan(self, keyspace_id: int, epoch: int) -> dict[int, bytes]:
        """全量扫描本 keyspace，合并 SST 与 memtable（模拟 LSM 归并）。"""
        runtime = self._runtime(keyspace_id, epoch)
        merged: dict[int, bytes] = {}
        for sst in runtime.ssts:
            merged.update(sst.records)
        merged.update(runtime.memtable)
        return dict(sorted(merged.items()))

    # ---------- 删除与恢复 ----------

    def drop_keyspace(self, keyspace_id: int) -> None:
        meta = self.manifest.get(keyspace_id)
        if meta is None:
            raise KeyspaceNotFound(str(keyspace_id))
        next_epoch = meta.epoch + 1  # epoch 推进，旧路由全部 fencing
        self.manifest.append_drop(keyspace_id, next_epoch)
        self.local_route.pop(keyspace_id, None)
        self._runtimes.pop(keyspace_id, None)
        self.allocator.release(meta.key_range)

    def recover(self) -> None:
        """模拟重启：Manifest 重放重建路由表，WAL 重放由 memtable 重建（略）。"""
        self._runtimes.clear()
        self.local_route.clear()
        for meta in self.manifest.replay().values():
            if meta.state == ACTIVE:
                self.local_route[meta.keyspace_id] = (meta.epoch, meta.key_range)
                runtime = _KeyspaceRuntime(meta)
                # 真实系统从磁盘打开 SST 文件；原型从持久化槽按文件名重建句柄
                runtime.ssts = [self._disk[name] for name in meta.sst_files]
                self._runtimes[meta.keyspace_id] = runtime
