"""新集群压缩器。

复制落地的分片先以未压缩形态服务查询(热路径不被压缩阻塞), 压缩器按
``max_delay_ms``(默认 5 分钟)延后处理。压缩是就地表示替换: 校验和与
数据点完全不变, 因此对查询结果与单权威版本没有任何影响。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .clock import SimClock
from .cluster import Cluster


@dataclass
class CompressionRecord:
    key: tuple[str, int, int]
    arrived_ms: int
    compressed_ms: int | None

    @property
    def lag_ms(self) -> int | None:
        if self.compressed_ms is None:
            return None
        return self.compressed_ms - self.arrived_ms


@dataclass
class Compressor:
    new: Cluster
    clock: SimClock
    max_delay_ms: int = 5 * 60 * 1000
    compress_per_mb_ms: float = 40.0
    records: dict[tuple[str, int, int], CompressionRecord] = field(
        default_factory=dict)

    def mark_arrived(self, key: tuple[str, int, int]) -> None:
        self.records.setdefault(
            key, CompressionRecord(key, self.clock.now_ms(), None))

    def pending(self) -> list[tuple[str, int, int]]:
        return [key for key, rec in self.records.items()
                if rec.compressed_ms is None and self.new.has(key)]

    def overdue(self) -> list[tuple[str, int, int]]:
        deadline = self.clock.now_ms() - self.max_delay_ms
        return [key for key, rec in self.records.items()
                if rec.compressed_ms is None
                and rec.arrived_ms <= deadline and self.new.has(key)]

    def compress_due(self, rng, limit: int | None = None) -> int:
        """压缩已到达但未压缩的分片, 返回处理片数。"""
        keys = self.pending()
        if limit is not None:
            keys = keys[:limit]
        processed = 0
        for key in keys:
            segment = self.new.get(key)
            if segment.compressed:
                self.records[key].compressed_ms = self.clock.now_ms()
                continue
            mb = max(1.0, segment.logical_bytes / (1024 * 1024))
            self.clock.advance(int(self.compress_per_mb_ms * mb)
                               + rng.randint(0, 5))
            self.new.replace_compressed(segment.with_compression(True))
            self.records[key].compressed_ms = self.clock.now_ms()
            processed += 1
        return processed

    def max_lag_ms(self) -> int:
        lags = [rec.lag_ms for rec in self.records.values()
                if rec.lag_ms is not None]
        return max(lags, default=0)

    def within_budget(self) -> bool:
        return self.max_lag_ms() <= self.max_delay_ms
