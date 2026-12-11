"""Clock abstractions.

Expiration arithmetic uses integer microseconds.  Keeping the fake clock in
integer units makes the 60 second and 600 second boundaries deterministic
without floating-point rounding.
"""

from __future__ import annotations

import time
from typing import Protocol


class Clock(Protocol):
    def now_us(self) -> int:
        """Return the current time in microseconds since the Unix epoch."""


class SystemClock:
    """Wall clock backed by ``time.time_ns``."""

    def now_us(self) -> int:
        return time.time_ns() // 1_000

    def now_seconds(self) -> float:
        return time.time()


class FakeClock:
    """Deterministic clock with an integer-microsecond internal value."""

    def __init__(self, start_us: int = 0) -> None:
        self._now_us = int(start_us)

    def now_us(self) -> int:
        return self._now_us

    def set_us(self, value_us: int) -> None:
        self._now_us = int(value_us)

    def advance_us(self, delta_us: int) -> int:
        self._now_us += int(delta_us)
        return self._now_us

    def advance_seconds(self, seconds: float) -> int:
        return self.advance_us(int(round(float(seconds) * 1_000_000)))

    def advance_milliseconds(self, milliseconds: float) -> int:
        return self.advance_us(int(round(float(milliseconds) * 1_000)))
