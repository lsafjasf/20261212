"""Clock abstractions used by deterministic SLO simulations."""

from __future__ import annotations

import time
from typing import Protocol


class Clock(Protocol):
    def now_ms(self) -> int: ...

    def advance(self, milliseconds: int) -> None: ...


class SystemClock:
    """Real monotonic clock; advance is a no-op for in-process reference steps."""

    def now_ms(self) -> int:
        return time.monotonic_ns() // 1_000_000

    def advance(self, milliseconds: int) -> None:
        return None

    def since(self, started_ms: int) -> int:
        return self.now_ms() - started_ms


class SimClock:
    """Deterministic virtual clock for capacity and cutover simulations."""

    def __init__(self, now_ms: int = 0) -> None:
        self._now_ms = now_ms

    def now_ms(self) -> int:
        return self._now_ms

    def advance(self, milliseconds: int) -> None:
        if milliseconds < 0:
            raise ValueError("cannot move clock backwards")
        self._now_ms += int(milliseconds)

    def since(self, started_ms: int) -> int:
        return self._now_ms - started_ms
