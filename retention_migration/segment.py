"""不可变时间窗分片。

一个 :class:`Segment` 覆盖某个序列的一个固定宽度时间窗, 采用左闭右开
区间 ``[start_ms, start_ms + width_ms)``。分片一旦密封(seal)即不可变,
后续复制、归属切换、压缩都以分片为最小单位, 这是零缺口/零重复的基础。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Point:
    series_id: str
    ts_ms: int
    value: float

    def key(self) -> tuple[str, int]:
        return (self.series_id, self.ts_ms)


@dataclass(frozen=True, slots=True)
class Window:
    series_id: str
    start_ms: int
    width_ms: int

    @property
    def end_ms(self) -> int:
        return self.start_ms + self.width_ms

    def contains(self, ts_ms: int) -> bool:
        return self.start_ms <= ts_ms < self.end_ms

    def key(self) -> tuple[str, int, int]:
        return (self.series_id, self.start_ms, self.width_ms)


def window_of(series_id: str, ts_ms: int, width_ms: int) -> Window:
    if width_ms <= 0:
        raise ValueError("window width must be positive")
    start = (ts_ms // width_ms) * width_ms
    return Window(series_id, start, width_ms)


class SegmentImmutableError(RuntimeError):
    pass


class Segment:
    """已密封的不可变分片。

    ``logical_bytes`` 是仿真里的逻辑数据量(用于内存预算与复制耗时建模),
    与实际对象大小解耦, 保证仿真本身不占用等量内存。
    """

    def __init__(self, window: Window, points: list[Point],
                 logical_bytes: int, compressed: bool = False) -> None:
        self._validate(window, points)
        self.window = window
        self.points = tuple(sorted(points, key=Point.key))
        self.logical_bytes = int(logical_bytes)
        self.compressed = bool(compressed)
        self.checksum = self._digest()

    @staticmethod
    def _validate(window: Window, points: list[Point]) -> None:
        seen: set[tuple[str, int]] = set()
        for point in points:
            if point.series_id != window.series_id:
                raise ValueError("point belongs to a different series")
            if not window.contains(point.ts_ms):
                raise ValueError("point outside window bounds")
            if point.key() in seen:
                raise ValueError("duplicate (series, timestamp) in segment")
            seen.add(point.key())

    def _digest(self) -> str:
        h = hashlib.sha256()
        h.update(repr(self.window.key()).encode("utf-8"))
        for point in self.points:
            h.update(
                f"{point.series_id}|{point.ts_ms}|{point.value!r}".encode())
        return h.hexdigest()

    @property
    def count(self) -> int:
        return len(self.points)

    def with_compression(self, compressed: bool) -> "Segment":
        clone = Segment.__new__(Segment)
        clone.window = self.window
        clone.points = self.points
        clone.logical_bytes = self.logical_bytes
        clone.compressed = compressed
        clone.checksum = self.checksum
        return clone

    def key(self) -> tuple[str, int, int]:
        return self.window.key()

    def __repr__(self) -> str:
        return (f"Segment(series={self.window.series_id}, "
                f"start={self.window.start_ms}, count={self.count}, "
                f"compressed={self.compressed})")
