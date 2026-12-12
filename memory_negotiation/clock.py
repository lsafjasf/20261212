"""Clock abstractions used by deterministic simulations and production runs."""

from __future__ import annotations

import time
from typing import Callable


class MonotonicClock:
    """Production clock backed by ``time.monotonic``."""

    @staticmethod
    def now() -> float:
        return time.monotonic()


class VirtualClock:
    """Manual clock for reproducible SLO and pause-budget simulations."""

    def __init__(self, start: float = 0.0) -> None:
        self._now = float(start)

    def now(self) -> float:
        return self._now

    def advance(self, seconds: float) -> float:
        if seconds < 0:
            raise ValueError("virtual clock cannot move backwards")
        self._now += float(seconds)
        return self._now


Clock = Callable[[], float]
