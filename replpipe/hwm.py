"""Concurrent high-water mark tracking for replicated logs.

Every replica independently acknowledges the highest LSN it has durably
stored. The cluster high-water mark (HWM) is the minimum ack across all
replicas: every record at or below the HWM is present on every replica.

Acks are strictly monotonic per replica. A regression is rejected rather
than silently applied, so the durable boundary can never move backwards.
"""

from __future__ import annotations

import heapq
import threading
from collections.abc import Iterable

from .errors import AckRegressionError, ConfirmationTimeout

INITIAL_LSN = -1


class HighWatermarkTracker:
    def __init__(self, replica_ids: Iterable[str]):
        ids = list(replica_ids)
        if not ids:
            raise ValueError("at least one replica is required")
        if len(set(ids)) != len(ids):
            raise ValueError("replica ids must be unique")
        self._acks: dict[str, int] = {rid: INITIAL_LSN for rid in ids}
        # Min-heap of (lsn, replica_id) with lazy replacement of stale rows.
        self._heap: list[tuple[int, str]] = [(INITIAL_LSN, rid) for rid in ids]
        heapq.heapify(self._heap)
        self._condition = threading.Condition(threading.RLock())

    @property
    def replica_ids(self) -> tuple[str, ...]:
        return tuple(self._acks)

    def acked_lsn(self, replica_id: str) -> int:
        with self._condition:
            return self._acks[replica_id]

    @property
    def watermark(self) -> int:
        """Highest LSN durable on every replica (``-1`` when nothing is)."""
        with self._condition:
            return self._current_watermark()

    def _current_watermark(self) -> int:
        while self._heap:
            lsn, rid = self._heap[0]
            if self._acks.get(rid) == lsn:
                return lsn
            heapq.heappop(self._heap)
        return INITIAL_LSN

    def advance(self, replica_id: str, lsn: int) -> int:
        """Record a monotonic ack and return the new high-water mark."""
        if not isinstance(lsn, int) or isinstance(lsn, bool):
            raise TypeError("lsn must be an integer")
        with self._condition:
            try:
                previous = self._acks[replica_id]
            except KeyError as exc:
                raise KeyError(f"unknown replica: {replica_id!r}") from exc
            if lsn < previous:
                raise AckRegressionError(
                    f"replica {replica_id!r} ack regressed {previous} -> {lsn}"
                )
            if lsn == previous:
                return self._current_watermark()
            self._acks[replica_id] = lsn
            heapq.heappush(self._heap, (lsn, replica_id))
            hwm = self._current_watermark()
            self._condition.notify_all()
            return hwm

    def wait_for(self, target_lsn: int, timeout: float | None = None) -> int:
        """Block until the HWM reaches ``target_lsn``; returns the final HWM."""
        with self._condition:
            if not self._condition.wait_for(
                lambda: self._current_watermark() >= target_lsn, timeout=timeout
            ):
                raise ConfirmationTimeout(
                    f"hwm {self._current_watermark()} < target {target_lsn}"
                )
            return self._current_watermark()

    def snapshot(self) -> dict[str, int]:
        with self._condition:
            return dict(self._acks)
