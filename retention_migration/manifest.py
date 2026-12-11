"""窗口权威归属清单。

清单是"单权威版本"的唯一事实来源: 任意时刻每个窗口至多有一个属主,
查询路由与写入归属都以它为准。条目状态机::

    OLD_SOLE -> REPLICATING -> COPYING -> NEW_SOLE -> RELEASED

``OLD_SOLE`` 旧集群独占; ``REPLICATING`` 后台复制中, 属主仍是旧集群;
``COPYING`` 临界区内尾部追赶, 旧集群冻结该窗口写入; ``NEW_SOLE``
新集群独占并对外服务; ``RELEASED`` 旧集群副本已删除, 仅新集群保留。
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

OLD = "old"
NEW = "new"


class OwnershipState(str, Enum):
    OLD_SOLE = "OLD_SOLE"
    REPLICATING = "REPLICATING"
    COPYING = "COPYING"
    NEW_SOLE = "NEW_SOLE"
    RELEASED = "RELEASED"


# 只允许沿状态机向前迁移; 回滚通过显式回退表回到上一稳定态。
FORWARD = {
    OwnershipState.OLD_SOLE: {OwnershipState.REPLICATING},
    OwnershipState.REPLICATING: {OwnershipState.COPYING},
    OwnershipState.COPYING: {OwnershipState.NEW_SOLE},
    OwnershipState.NEW_SOLE: {OwnershipState.RELEASED},
    OwnershipState.RELEASED: set(),
}

ROLLBACK = {
    OwnershipState.REPLICATING: OwnershipState.OLD_SOLE,
    OwnershipState.COPYING: OwnershipState.REPLICATING,
}

# 哪个集群是当前对外服务的权威属主。
AUTHORITATIVE_OWNER = {
    OwnershipState.OLD_SOLE: OLD,
    OwnershipState.REPLICATING: OLD,
    OwnershipState.COPYING: OLD,
    OwnershipState.NEW_SOLE: NEW,
    OwnershipState.RELEASED: NEW,
}


class ManifestConflict(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class Entry:
    key: tuple[str, int, int]
    state: OwnershipState
    owner: str
    checksum: str
    logical_bytes: int
    version: int


class Manifest:
    """强一致元数据存储的内存仿真, 写操作带版本号 CAS。"""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, int, int], Entry] = {}

    def register(self, key: tuple[str, int, int], checksum: str,
                 logical_bytes: int) -> Entry:
        if key in self._entries:
            raise ManifestConflict(f"window already registered: {key}")
        entry = Entry(key, OwnershipState.OLD_SOLE, OLD,
                      checksum, logical_bytes, version=1)
        self._entries[key] = entry
        return entry

    def get(self, key: tuple[str, int, int]) -> Entry:
        return self._entries[key]

    def contains(self, key: tuple[str, int, int]) -> bool:
        return key in self._entries

    def all_entries(self) -> list[Entry]:
        return list(self._entries.values())

    def transition(self, key: tuple[str, int, int],
                   target: OwnershipState,
                   expected_version: int | None = None) -> Entry:
        entry = self._entries[key]
        if expected_version is not None and entry.version != expected_version:
            raise ManifestConflict(
                f"CAS failed for {key}: v{entry.version} != v{expected_version}")
        if target not in FORWARD[entry.state]:
            raise ManifestConflict(
                f"illegal transition {entry.state} -> {target} for {key}")
        owner = AUTHORITATIVE_OWNER[target]
        new_entry = Entry(key, target, owner, entry.checksum,
                          entry.logical_bytes, entry.version + 1)
        self._entries[key] = new_entry
        return new_entry

    def rollback(self, key: tuple[str, int, int]) -> Entry:
        entry = self._entries[key]
        if entry.state not in ROLLBACK:
            raise ManifestConflict(f"cannot rollback state {entry.state}")
        target = ROLLBACK[entry.state]
        owner = AUTHORITATIVE_OWNER[target]
        new_entry = Entry(key, target, owner, entry.checksum,
                          entry.logical_bytes, entry.version + 1)
        self._entries[key] = new_entry
        return new_entry

    def authoritative_owner(self, key: tuple[str, int, int]) -> str:
        return self._entries[key].owner
