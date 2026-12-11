"""Leader-side replication pipeline with concurrent high-water confirmations.

The leader durably appends each record to its own commit log, fans it out to
every replica's bounded queue, and lets each replica acknowledge independently.
The high-water mark only advances when all replicas have caught up, so a
confirmation always names a boundary that is durable on every replica.
"""

from __future__ import annotations
import threading
from collections import OrderedDict
from dataclasses import dataclass

from .hwm import HighWatermarkTracker, INITIAL_LSN
from .log import CommitLog
from .replica import Replica


@dataclass(frozen=True)
class PipelineStats:
    submitted: int
    duplicate_submissions: int
    committed_on_leader: int
    watermark: int


class ReplicationPipeline:
    def __init__(
        self,
        base_dir: str,
        replica_dirs: dict[str, str],
        *,
        queue_size: int = 1024,
        fsync: bool = True,
        dedupe_cache_size: int = 8192,
    ):
        if not replica_dirs:
            raise ValueError("at least one replica is required")
        self._leader_log = CommitLog(f"{base_dir}/leader", fsync=fsync)
        self._tracker = HighWatermarkTracker(replica_dirs.keys())
        self._replicas: dict[str, Replica] = {
            rid: Replica(
                rid,
                path,
                queue_size=queue_size,
                fsync=fsync,
                on_ack=self._handle_ack,
            )
            for rid, path in replica_dirs.items()
        }
        self._submit_lock = threading.Lock()
        self._inflight: OrderedDict[bytes, int] = OrderedDict()
        self._dedupe_cache_size = dedupe_cache_size
        self._duplicate_submissions = 0
        self._closed = False

    def _handle_ack(self, replica_id: str, lsn: int) -> None:
        self._tracker.advance(replica_id, lsn)

    @property
    def watermark(self) -> int:
        return self._tracker.watermark

    @property
    def last_lsn(self) -> int:
        return self._leader_log.last_lsn

    def submit(self, payload: bytes, *, dedupe_key: bytes | None = None) -> int:
        """Durably append and fan out one record; returns its LSN.

        Retrying with the same ``dedupe_key`` returns the original LSN and
        performs no extra append, so duplicate submissions stay at zero.
        """
        if not isinstance(payload, bytes):
            raise TypeError("payload must be bytes")
        key = payload if dedupe_key is None else dedupe_key
        with self._submit_lock:
            existing = self._inflight.get(key)
            if existing is not None:
                self._duplicate_submissions += 1
                self._inflight.move_to_end(key)
                return existing
            lsn = self._leader_log.last_lsn + 1
            self._leader_log.append(lsn, payload)
            self._inflight[key] = lsn
            if len(self._inflight) > self._dedupe_cache_size:
                self._inflight.popitem(last=False)
        for replica in self._replicas.values():
            replica.offer(lsn, payload)
        return lsn

    def confirm_replica(self, replica_id: str) -> int:
        """Refresh the ack of one replica from its durable log position."""
        replica = self._replicas[replica_id]
        replica.drain()
        return self._tracker.advance(replica_id, replica.acked_lsn)

    def confirm_all(self) -> int:
        """Acknowledge every replica once and return the resulting HWM."""
        for replica_id, replica in self._replicas.items():
            replica.drain()
            self._tracker.advance(replica_id, replica.acked_lsn)
        return self._tracker.watermark

    def wait_until_durable(self, lsn: int, timeout: float | None = None) -> int:
        """Block until every replica has durably stored through ``lsn``."""
        self.confirm_all()
        return self._tracker.wait_for(lsn, timeout=timeout)

    def stats(self) -> PipelineStats:
        return PipelineStats(
            submitted=max(self._leader_log.last_lsn + 1, 0),
            duplicate_submissions=self._duplicate_submissions,
            committed_on_leader=max(self._leader_log.last_lsn + 1, 0),
            watermark=self._tracker.watermark,
        )

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for replica in self._replicas.values():
            replica.close()
        self._leader_log.close()

    def __enter__(self) -> "ReplicationPipeline":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


__all__ = ["ReplicationPipeline", "PipelineStats", "INITIAL_LSN"]
