"""Small SLO measurement helpers."""

from __future__ import annotations

import os
import statistics
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Sequence


def percentile(samples_ms: Sequence[float], percent: float) -> float:
    """Return a nearest-rank percentile in milliseconds."""
    if not samples_ms:
        return 0.0
    if not 0.0 <= percent <= 100.0:
        raise ValueError("percent must be between 0 and 100")
    ordered = sorted(samples_ms)
    if percent == 0:
        return ordered[0]
    rank = max(1, min(len(ordered), int((percent / 100.0) * len(ordered) + 0.999999)))
    return ordered[rank - 1]


def latency_summary(samples_ns: Sequence[int]) -> dict[str, float]:
    samples_ms = [value_ns / 1_000_000.0 for value_ns in samples_ns]
    if not samples_ms:
        return {"p50_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0, "samples": 0}
    return {
        "p50_ms": percentile(samples_ms, 50.0),
        "p99_ms": percentile(samples_ms, 99.0),
        "max_ms": max(samples_ms),
        "mean_ms": statistics.fmean(samples_ms),
        "samples": len(samples_ms),
    }


def directory_bytes(path: str | Path) -> int:
    """Sum apparent regular-file sizes beneath ``path``."""
    root = Path(path)
    if not root.exists():
        return 0
    total = 0
    for directory, _dirnames, filenames in os.walk(root):
        for filename in filenames:
            try:
                total += os.lstat(os.path.join(directory, filename)).st_size
            except FileNotFoundError:
                continue
    return total


class DirectorySampler:
    """Sample directory byte count on a fixed interval.

    The scenario uses a two millisecond interval to catch a short merge
    coexistence window that an end-of-run counter would miss.
    """

    def __init__(self, path: str | Path, interval_seconds: float = 0.002) -> None:
        self.path = Path(path)
        self.interval_seconds = float(interval_seconds)
        self.max_bytes = 0
        self.samples = 0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()

    def sample_once(self) -> int:
        value = directory_bytes(self.path)
        with self._lock:
            self.samples += 1
            if value > self.max_bytes:
                self.max_bytes = value
        return value

    def start(self) -> "DirectorySampler":
        if self._thread is not None and self._thread.is_alive():
            return self
        self._stop.clear()
        self.max_bytes = directory_bytes(self.path)
        self._thread = threading.Thread(
            target=self._run, name="disk-byte-sampler", daemon=True
        )
        self._thread.start()
        return self

    def _run(self) -> None:
        while not self._stop.wait(self.interval_seconds):
            try:
                self.sample_once()
            except OSError:
                continue

    def stop(self, timeout: float = 2.0) -> int:
        self._stop.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=timeout)
        self.sample_once()
        with self._lock:
            return self.max_bytes


@dataclass(slots=True)
class Gate:
    name: str
    ok: bool
    measured: str
    budget: str
    detail: str

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "ok": bool(self.ok),
            "measured": self.measured,
            "budget": self.budget,
            "detail": self.detail,
        }


@dataclass(slots=True)
class GCStats:
    cycles: int = 0
    candidate_tombstones: int = 0
    purged_keys: int = 0
    early_purged_keys: int = 0
    removed_segments: int = 0
    compacted_segments: int = 0
    freed_bytes: int = 0
    eligible_bytes: int = 0
    pinned_segments_skipped: int = 0
    snapshot_blocked: int = 0

    def merge(self, other: "GCStats") -> None:
        self.cycles += other.cycles
        self.candidate_tombstones += other.candidate_tombstones
        self.purged_keys += other.purged_keys
        self.early_purged_keys += other.early_purged_keys
        self.removed_segments += other.removed_segments
        self.compacted_segments += other.compacted_segments
        self.freed_bytes += other.freed_bytes
        self.eligible_bytes += other.eligible_bytes
        self.pinned_segments_skipped += other.pinned_segments_skipped
        self.snapshot_blocked += other.snapshot_blocked


def timed_call(callable_, *args, **kwargs):
    started = time.perf_counter_ns()
    result = callable_(*args, **kwargs)
    elapsed_ns = time.perf_counter_ns() - started
    return result, elapsed_ns


def ratio(numerator: int, denominator: int) -> float:
    if denominator <= 0:
        return 0.0 if numerator <= 0 else 1.0
    return numerator / denominator


def format_percent(value: float) -> str:
    return f"{value * 100:.1f}%"


def ensure_mapping_updates(target: dict[str, object], updates: Iterable[tuple[str, object]]) -> None:
    for key, value in updates:
        target[key] = value


@dataclass(slots=True)
class BenchmarkResult:
    samples_ns: list[int] = field(default_factory=list)
    p99_ms: float = 0.0
    p50_ms: float = 0.0
    max_ms: float = 0.0

    @classmethod
    def from_ns(cls, samples_ns: Sequence[int]) -> "BenchmarkResult":
        summary = latency_summary(list(samples_ns))
        return cls(
            samples_ns=list(samples_ns),
            p99_ms=float(summary["p99_ms"]),
            p50_ms=float(summary["p50_ms"]),
            max_ms=float(summary["max_ms"]),
        )
