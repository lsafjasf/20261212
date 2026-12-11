"""Background GC scheduler."""

from __future__ import annotations

import threading
from typing import Callable

from .engine import TombstoneEngine
from .metrics import GCStats


class BackgroundScheduler:
    """Run ``engine.gc_cycle`` on a daemon thread at a fixed interval."""

    def __init__(
        self,
        engine: TombstoneEngine,
        interval_seconds: float = 0.05,
        *,
        on_error: Callable[[BaseException], None] | None = None,
    ) -> None:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive")
        self.engine = engine
        self.interval_seconds = float(interval_seconds)
        self.on_error = on_error
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._cycles = 0
        self._last_stats: GCStats | None = None
        self._lock = threading.Lock()

    def start(self) -> "BackgroundScheduler":
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return self
            self._stop_event.clear()
            self._wake_event.clear()
            self._thread = threading.Thread(
                target=self._run,
                name="tombstone-gc-scheduler",
                daemon=True,
            )
            self._thread.start()
        return self

    def tick(self) -> GCStats:
        stats = self.engine.gc_cycle()
        with self._lock:
            self._cycles += 1
            self._last_stats = stats
        return stats

    def _run(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.tick()
            except Exception as exc:  # scheduler must survive a bad cycle
                if self.on_error is not None:
                    try:
                        self.on_error(exc)
                    except Exception:
                        pass
            if self._stop_event.wait(self.interval_seconds):
                break
            self._wake_event.clear()

    def wake(self) -> None:
        self._wake_event.set()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        self._wake_event.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        with self._lock:
            self._thread = None

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    @property
    def cycles(self) -> int:
        with self._lock:
            return self._cycles

    def __enter__(self) -> "BackgroundScheduler":
        return self.start()

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.stop()
