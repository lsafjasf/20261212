"""键范围分配器：输出互不相交、按 RANGE_UNIT 对齐的半开区间。

分配状态持久化在 Manifest 中；本类只负责纯内存决策，崩溃后由
Manifest 重放重建 HWM 与 free-list。
"""

from dataclasses import dataclass

RANGE_UNIT = 1 << 48
MAX_KEYSPACE = 1 << 16


@dataclass(frozen=True)
class KeyRange:
    keyspace_id: int
    start: int
    end: int

    def contains(self, key: int) -> bool:
        return self.start <= key < self.end


class RangeAllocator:
    def __init__(self) -> None:
        self._hwm = 0
        self._free_list: list[KeyRange] = []

    def allocate(self, keyspace_id: int) -> KeyRange:
        if self._free_list:
            recycled = self._free_list.pop(0)
            return KeyRange(keyspace_id, recycled.start, recycled.end)
        if self._hwm >= MAX_KEYSPACE:
            raise RuntimeError("keyspace 数量已达上限")
        start = self._hwm * RANGE_UNIT
        self._hwm += 1
        return KeyRange(keyspace_id, start, start + RANGE_UNIT)

    def release(self, key_range: KeyRange) -> None:
        self._free_list.append(key_range)

    @property
    def hwm(self) -> int:
        return self._hwm
