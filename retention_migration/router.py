"""查询路由。

路由规则只有一条: 窗口的权威属主是谁就读谁, 禁止对同一窗口双端扇出,
因此不会出现重复版本; 跨窗口的范围查询按窗口键分别路由再拼接, 窗口
之间左闭右开、首尾相接, 因此不会出现时间点缺口。
"""

from __future__ import annotations
import random
from dataclasses import dataclass, field

from .clock import SimClock
from .cluster import Cluster
from .manifest import Manifest, OLD
from .segment import Point, Segment, Window, window_of


@dataclass
class QueryTrace:
    series_id: str
    start_ms: int
    end_ms: int
    latency_ms: int
    owners_seen: tuple[str, ...]
    points_returned: int


@dataclass
class Router:
    old: Cluster
    new: Cluster
    manifest: Manifest
    clock: SimClock
    rng: random.Random
    traces: list[QueryTrace] = field(default_factory=list)

    def _owner_cluster(self, key: tuple[str, int, int]) -> tuple[str, Cluster]:
        owner = self.manifest.authoritative_owner(key)
        return owner, (self.old if owner == OLD else self.new)

    def read_window(self, window: Window) -> Segment:
        key = window.key()
        owner, cluster = self._owner_cluster(key)
        segment = cluster.get(key)
        latency = cluster.get_latency_ms(self.rng, segment.logical_bytes)
        self.clock.advance(latency)
        self.traces.append(QueryTrace(
            window.series_id, window.start_ms, window.end_ms,
            latency, (owner,), segment.count))
        return segment

    def range_query(self, series_id: str, start_ms: int, end_ms: int,
                    width_ms: int) -> list[Point]:
        """半开区间 [start_ms, end_ms) 的跨窗口查询。"""
        if end_ms <= start_ms:
            return []
        begin = self.clock.now_ms()
        first = window_of(series_id, start_ms, width_ms)
        last = window_of(series_id, end_ms - 1, width_ms)
        points: list[Point] = []
        owners: list[str] = []
        start = first.start_ms
        while start <= last.start_ms:
            window = Window(series_id, start, width_ms)
            if not self.manifest.contains(window.key()):
                start += width_ms
                continue
            segment = self.read_window(window)
            owners.append(self.manifest.authoritative_owner(window.key()))
            for point in segment.points:
                if start_ms <= point.ts_ms < end_ms:
                    points.append(point)
            start += width_ms
        merged = sorted(points, key=Point.key)
        latency = self.clock.since(begin)
        self.traces.append(QueryTrace(
            series_id, start_ms, end_ms, latency,
            tuple(dict.fromkeys(owners)), len(merged)))
        self._assert_no_duplicates(merged)
        return merged

    @staticmethod
    def _assert_no_duplicates(points: list[Point]) -> None:
        keys = [point.key() for point in points]
        if len(keys) != len(set(keys)):
            raise RuntimeError("duplicate point returned by routed query")

    def percentile_latency_ms(self, percentile: float = 99.0) -> int:
        if not self.traces:
            return 0
        values = sorted(trace.latency_ms for trace in self.traces)
        index = min(len(values) - 1,
                    int(round((percentile / 100.0) * (len(values) - 1))))
        return values[index]
