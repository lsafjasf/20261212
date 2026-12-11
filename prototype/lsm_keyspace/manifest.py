"""Keyspace Manifest：元数据事实来源。

真实实现为追加日志 + 原子 rename；原型用内存列表模拟提交记录，
并保留每次提交的快照以便断言「挂载为单事务、无半挂载状态」。
"""

from dataclasses import dataclass, field

from .range_allocator import KeyRange

CREATING = "CREATING"
ACTIVE = "ACTIVE"
DROPPING = "DROPPING"
DROPPED = "DROPPED"
FAILED = "FAILED"


@dataclass
class KeyspaceMeta:
    keyspace_id: int
    epoch: int
    state: str
    key_range: KeyRange
    sst_files: list[str] = field(default_factory=list)


class Manifest:
    def __init__(self) -> None:
        self._records: list[dict] = []
        self._meta: dict[int, KeyspaceMeta] = {}
        self.committed_revisions = 0

    def append_create(self, meta: KeyspaceMeta) -> None:
        self._records.append({"op": "CREATE", "meta": meta})
        self._meta[meta.keyspace_id] = meta
        self.committed_revisions += 1

    def append_files(self, keyspace_id: int, epoch: int, files: list[str]) -> None:
        meta = self._meta[keyspace_id]
        if meta.epoch != epoch:
            from .errors import EpochStale

            raise EpochStale(f"ks={keyspace_id} epoch={epoch} 已过期")
        self._records.append({"op": "INGEST", "ks": keyspace_id, "files": files})
        meta.sst_files.extend(files)
        self.committed_revisions += 1

    def append_drop(self, keyspace_id: int, next_epoch: int) -> None:
        meta = self._meta[keyspace_id]
        self._records.append({"op": "DROP", "ks": keyspace_id})
        meta.state = DROPPED
        meta.epoch = next_epoch
        self.committed_revisions += 1

    def get(self, keyspace_id: int) -> KeyspaceMeta | None:
        return self._meta.get(keyspace_id)

    def all_meta(self) -> list[KeyspaceMeta]:
        return list(self._meta.values())

    def replay(self) -> dict[int, KeyspaceMeta]:
        """模拟崩溃恢复：从提交记录重建注册表。"""
        rebuilt: dict[int, KeyspaceMeta] = {}
        for record in self._records:
            if record["op"] == "CREATE":
                meta: KeyspaceMeta = record["meta"]
                rebuilt[meta.keyspace_id] = KeyspaceMeta(
                    meta.keyspace_id, meta.epoch, meta.state, meta.key_range,
                    list(meta.sst_files),
                )
            elif record["op"] == "INGEST":
                rebuilt[record["ks"]].sst_files.extend(record["files"])
            elif record["op"] == "DROP":
                rebuilt[record["ks"]].state = DROPPED
        return rebuilt
