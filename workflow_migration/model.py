"""Versioned run-state primitives shared by both coordination stores."""

from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, Optional


class Generation(Enum):
    """Storage generation. Values only increase, never wrap or reuse."""

    OLD = 1
    NEW = 2


class MigrationError(RuntimeError):
    """Base class for migration protocol violations."""


class StaleGenerationError(MigrationError):
    """An access used a route generation already fenced by the store."""

    def __init__(self, run_id: str, observed: Generation, fenced_at: int):
        super().__init__(
            f"run {run_id!r} touched generation {observed.name} "
            f"after fence epoch {fenced_at}"
        )
        self.run_id = run_id
        self.observed = observed
        self.fenced_epoch = fenced_at


@dataclass(frozen=True)
class StepRecord:
    """One completed step. A step is either fully present or absent."""

    step_index: int
    attempt: int
    effect_id: str
    checksum: str
    completed_at_ms: int


@dataclass
class RunRecord:
    """Full logical state of one workflow run directory."""

    run_id: str
    version: int
    steps: Dict[int, StepRecord] = field(default_factory=dict)
    done: bool = False
    updated_at_ms: int = 0

    def checksum(self) -> str:
        digest = hashlib.sha256()
        digest.update(self.run_id.encode("utf-8"))
        digest.update(b"\x00")
        digest.update(str(self.version).encode("ascii"))
        digest.update(b"\x00")
        digest.update(b"1" if self.done else b"0")
        for index in sorted(self.steps):
            step = self.steps[index]
            digest.update(str(step.step_index).encode("ascii"))
            digest.update(b"\x00")
            digest.update(step.effect_id.encode("utf-8"))
            digest.update(b"\x00")
            digest.update(step.checksum.encode("utf-8"))
            digest.update(b"\x00")
        return digest.hexdigest()

    def snapshot(self) -> "RunRecord":
        return RunRecord(
            run_id=self.run_id,
            version=self.version,
            steps=dict(sorted(self.steps.items())),
            done=self.done,
            updated_at_ms=self.updated_at_ms,
        )


@dataclass(frozen=True)
class Route:
    """Routing decision for one run at one migration epoch."""

    epoch: int
    generation: Generation
    run_version: int
    checksum: str


@dataclass(frozen=True)
class Fence:
    """Fence installed on a store when its generation is retired."""

    epoch: int
    generation: Generation


class RouteRegistry:
    """Linearizable control-plane pointer for the global migration epoch."""

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.RLock())
        self._epoch = 1

    def current_epoch(self) -> int:
        with self._cond:
            return self._epoch

    def advance(self) -> int:
        with self._cond:
            self._epoch += 1
            self._cond.notify_all()
            return self._epoch

    def wait_for(self, epoch: int, timeout: Optional[float] = None) -> bool:
        with self._cond:
            return self._cond.wait_for(
                lambda: self._epoch >= epoch, timeout=timeout
            )
