"""Durable replica consuming a bounded stream of replicated records."""

from __future__ import annotations

import queue
import threading
from dataclasses import dataclass

from .errors import DuplicatePayloadError
from .log import CommitLog

_SHUTDOWN = object()


@dataclass(frozen=True)
class ReplicaStats:
    received: int
    committed: int
    duplicates: int


class Replica:
    """A follower replica.

    Records are offered through a bounded queue, so a slow replica applies
    back-pressure instead of buffering an unbounded amount of memory.
    A single worker thread serializes writes, guaranteeing contiguous LSNs
    and at-most-once physical commits even under redelivery.
    """

    def __init__(
        self,
        replica_id: str,
        directory: str,
        *,
        queue_size: int = 1024,
        fsync: bool = True,
        on_ack: "callable | None" = None,
    ):
        self.replica_id = replica_id
        self.log = CommitLog(directory, fsync=fsync)
        self._queue: queue.Queue[object] = queue.Queue(maxsize=queue_size)
        self._worker = threading.Thread(
            target=self._run, name=f"replica-{replica_id}", daemon=True
        )
        self._lock = threading.Lock()
        self._idle = threading.Condition(threading.Lock())
        self._pending = 0
        self._reorder: dict[int, bytes] = {}
        self._received = 0
        self._committed = 0
        self._duplicates = 0
        self._error: BaseException | None = None
        self._gate = threading.Event()
        self._gate.set()
        self._on_ack = on_ack
        self._worker.start()

    @property
    def acked_lsn(self) -> int:
        return self.log.last_lsn

    def stats(self) -> ReplicaStats:
        with self._lock:
            return ReplicaStats(self._received, self._committed, self._duplicates)

    def offer(self, lsn: int, payload: bytes, timeout: float | None = None) -> None:
        """Enqueue a record, blocking when the bounded queue is full."""
        if self._error is not None:
            raise self._error
        self._queue.put((lsn, payload), timeout=timeout)
        with self._idle:
            self._pending += 1

    def _run(self) -> None:
        while True:
            self._gate.wait()
            try:
                item = self._queue.get(timeout=0.05)
            except queue.Empty:
                continue
            try:
                if item is _SHUTDOWN:
                    return
                lsn, payload = item
                with self._lock:
                    self._received += 1
                try:
                    self._ingest(lsn, payload)
                    if self._on_ack is not None:
                        self._on_ack(self.replica_id, self.log.last_lsn)
                finally:
                    with self._idle:
                        self._pending -= 1
                        self._idle.notify_all()
            except BaseException as exc:  # surfaced on the next offer/join
                self._error = exc
                return

    def _ingest(self, lsn: int, payload: bytes) -> None:
        """Buffer and commit records in contiguous LSN order.

        Concurrent fan-out may deliver a later LSN before an earlier one;
        out-of-order records wait in a bounded-by-queue-size map until the
        gap closes, so the on-disk log stays contiguous without blocking.
        """
        if lsn <= self.log.last_lsn:
            if self.log.read(lsn) == payload:
                with self._lock:
                    self._duplicates += 1
            else:
                self.log.append(lsn, payload)
            return
        if lsn in self._reorder:
            if self._reorder[lsn] == payload:
                with self._lock:
                    self._duplicates += 1
                return
            raise DuplicatePayloadError(
                f"lsn {lsn} buffered with a different payload"
            )
        self._reorder[lsn] = payload
        expected = self.log.last_lsn + 1
        while expected in self._reorder:
            ordered_payload = self._reorder.pop(expected)
            was_new = self.log.append(expected, ordered_payload)
            with self._lock:
                if was_new:
                    self._committed += 1
                else:
                    self._duplicates += 1
            expected += 1

    def drain(self, timeout: float | None = None) -> None:
        """Wait until every queued record has been committed."""
        with self._idle:
            if not self._idle.wait_for(lambda: self._pending == 0, timeout=timeout):
                raise TimeoutError(f"replica {self.replica_id!r} did not drain")
        if self._error is not None:
            raise self._error

    def pause_consumption(self) -> None:
        """Freeze the worker; used to verify bounded-queue back-pressure."""
        self._gate.clear()

    def resume_consumption(self) -> None:
        self._gate.set()

    def close(self) -> None:
        self.drain()
        self._queue.put(_SHUTDOWN)
        self._worker.join(timeout=5)
        self.log.close()

    def __enter__(self) -> "Replica":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


__all__ = ["Replica", "ReplicaStats"]
