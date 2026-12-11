"""确定性仿真负载: 生成多个序列的密封时间窗分片并注册到旧集群。"""

from __future__ import annotations

import random

from retention_migration.cluster import Cluster, LatencyModel
from retention_migration.manifest import Manifest
from retention_migration.segment import Point, Segment, Window


def build_dataset(
    old: Cluster,
    manifest: Manifest,
    rng: random.Random,
    series_count: int = 6,
    windows_per_series: int = 8,
    width_ms: int = 60_000,
    points_per_window: int = 120,
    logical_kb: int = 512,
) -> list[tuple[str, int, int]]:
    """在旧集群生成不可变分片并登记清单, 返回全部窗口键。"""
    keys: list[tuple[str, int, int]] = []
    logical_bytes = logical_kb * 1024
    for series_idx in range(series_count):
        series_id = f"series-{series_idx:02d}"
        for window_idx in range(windows_per_series):
            start = window_idx * width_ms
            window = Window(series_id, start, width_ms)
            points = [
                Point(series_id, start + rng.randrange(width_ms),
                      rng.random())
                for _ in range(points_per_window)
            ]
            unique = {point.ts_ms: point for point in points}
            points = sorted(unique.values(), key=Point.key)
            segment = Segment(window, points, logical_bytes)
            old.put(segment)
            manifest.register(window.key(), segment.checksum, logical_bytes)
            keys.append(window.key())
    return keys


def default_components(rng_seed: int = 20261212):
    from retention_migration.clock import SimClock

    rng = random.Random(rng_seed)
    clock = SimClock()
    old = Cluster("old-hot", LatencyModel())
    new = Cluster("new-cluster", LatencyModel())
    manifest = Manifest()
    return rng, clock, old, new, manifest
