"""后台复制与临界区尾部追赶。

复制以分片为单位、分块幂等传输:
  * 后台阶段(REPLICATING)把旧集群已密封分片复制到新集群, 允许失败重试;
  * 临界区阶段(COPYING)只复制剩余尾部, 尾部大小受 ``tail_bytes_limit``
    约束, 从而把临界区耗时压在切换预算内;
  * 任意时刻传输缓冲的逻辑字节不超过 ``buffer_budget_bytes``(默认 256MB)。
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from .clock import SimClock
from .cluster import ChecksumMismatch, Cluster
from .manifest import OLD, Manifest, OwnershipState
from .segment import Segment


class TailTooLarge(RuntimeError):
    pass


class BudgetExceeded(RuntimeError):
    pass


@dataclass
class ReplicatorStats:
    chunks_copied: int = 0
    bytes_copied: int = 0
    retries: int = 0
    max_inflight_bytes: int = 0
    elapsed_ms: int = 0
    failures_injected: int = 0


@dataclass
class Replicator:
    old: Cluster
    new: Cluster
    manifest: Manifest
    clock: SimClock
    rng: random.Random
    chunk_bytes: int = 8 * 1024 * 1024
    buffer_budget_bytes: int = 256 * 1024 * 1024
    tail_bytes_limit: int = 64 * 1024 * 1024
    background_window_cap: int | None = None
    fail_next: int = 0
    stats: ReplicatorStats = field(default_factory=ReplicatorStats)
    _inflight_bytes: int = 0

    def _reserve(self, size: int) -> None:
        if self._inflight_bytes + size > self.buffer_budget_bytes:
            raise BudgetExceeded(
                f"replication buffer budget {self.buffer_budget_bytes} exceeded")
        self._inflight_bytes += size
        self.stats.max_inflight_bytes = max(
            self.stats.max_inflight_bytes, self._inflight_bytes)

    def _release(self, size: int) -> None:
        self._inflight_bytes -= size

    def _maybe_fail(self) -> None:
        if self.fail_next > 0:
            self.fail_next -= 1
            self.stats.failures_injected += 1
            raise ConnectionError("injected transient network failure")

    def _transfer_segment(self, segment: Segment) -> None:
        """分块传输单个分片, 块级幂等, 瞬时缓冲受预算约束。"""
        remaining = segment.logical_bytes
        while remaining > 0:
            block = min(self.chunk_bytes, remaining)
            self._reserve(block)
            try:
                self._maybe_fail()
                self.clock.advance(
                    self.old.get_latency_ms(self.rng, block)
                    + self.new.put_latency_ms(self.rng, block))
                remaining -= block
                self.stats.bytes_copied += block
                self.stats.chunks_copied += 1
            finally:
                self._release(block)
        self.new.put(segment)

    def _retry(self, fn, *args, attempts: int = 3) -> None:
        for attempt in range(attempts):
            try:
                fn(*args)
                return
            except (ConnectionError, ChecksumMismatch) as exc:
                self.stats.retries += 1
                if attempt == attempts - 1:
                    raise
                self.clock.advance(50)

    def replicate_window(self, key: tuple[str, int, int],
                         max_rounds: int = 1000) -> bool:
        """后台复制一轮; 分片已在新集群则跳过(幂等)。返回是否已追平。"""
        entry = self.manifest.get(key)
        if entry.state not in (OwnershipState.REPLICATING,
                               OwnershipState.COPYING):
            return self.new.has(key)
        if self.manifest.authoritative_owner(key) != OLD:
            return self.new.has(key)
        if not self.old.has(key):
            return self.new.has(key)
        segment = self.old.get(key)
        if (self.background_window_cap is not None
                and not self.new.has(key)
                and segment.logical_bytes > self.background_window_cap):
            return False
        if not self.new.has(key):
            self._retry(self._transfer_segment, segment)
        return self._verify_tail(key)

    def _pending_bytes(self, key: tuple[str, int, int]) -> int:
        if self.new.has(key):
            return 0
        return self.manifest.get(key).logical_bytes

    def _verify_tail(self, key: tuple[str, int, int]) -> bool:
        if not self.new.has(key):
            return False
        source = self.old.get(key)
        replica = self.new.get(key)
        self.clock.advance(
            self.old.latency.verify_base_ms
            + self.new.latency.verify_base_ms)
        return source.checksum == replica.checksum and source.points == replica.points

    def catch_up_tail(self, keys: list[tuple[str, int, int]]) -> int:
        """临界区内的有界尾部追赶, 返回临界区耗时(毫秒)。"""
        start = self.clock.now_ms()
        total_pending = sum(self._pending_bytes(key) for key in keys)
        if total_pending > self.tail_bytes_limit:
            raise TailTooLarge(
                f"pending tail {total_pending}B exceeds limit "
                f"{self.tail_bytes_limit}B; defer cutover to next batch")
        for key in keys:
            if self._pending_bytes(key) > 0:
                self._retry(self._transfer_segment, self.old.get(key))
            if not self._verify_tail(key):
                raise ChecksumMismatch(f"tail verification failed for {key}")
        self.stats.elapsed_ms += self.clock.since(start)
        return self.clock.since(start)
