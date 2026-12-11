from __future__ import annotations

from collections import deque
from dataclasses import dataclass


@dataclass(slots=True)
class _LatencySample:
    at_s: float
    bucket: int


class RollingLatency:
    """O(1) update and bounded-cost p99 over a time window."""

    def __init__(
        self,
        window_s: float,
        bucket_ms: float = 1.0,
        max_latency_ms: float = 10_000.0,
    ) -> None:
        if window_s <= 0 or bucket_ms <= 0 or max_latency_ms <= 0:
            raise ValueError("window and resolution must be positive")
        self.window_s = window_s
        self.bucket_ms = bucket_ms
        self._bucket_count = int(max_latency_ms / bucket_ms) + 1
        self._samples: deque[_LatencySample] = deque()
        self._buckets = [0] * self._bucket_count
        self._count = 0

    def observe(self, latency_ms: float, at_s: float) -> None:
        bucket = min(
            self._bucket_count - 1,
            max(0, int(latency_ms / self.bucket_ms)),
        )
        self._expire(at_s)
        self._samples.append(_LatencySample(at_s, bucket))
        self._buckets[bucket] += 1
        self._count += 1

    def p99(self, now_s: float | None = None) -> float:
        if now_s is not None:
            self._expire(now_s)
        if self._count == 0:
            return 0.0
        target = max(1, (self._count * 99 + 99) // 100)
        seen = 0
        for bucket, count in enumerate(self._buckets):
            seen += count
            if seen >= target:
                return (bucket + 1) * self.bucket_ms
        return self._bucket_count * self.bucket_ms

    def _expire(self, now_s: float) -> None:
        cutoff = now_s - self.window_s
        samples = self._samples
        buckets = self._buckets
        while samples and samples[0].at_s < cutoff:
            sample = samples.popleft()
            buckets[sample.bucket] -= 1
            self._count -= 1
