"""Tier classification and expiration policy.

Two cohorts receive different reclamation windows:

* ``COLD``: long-unread data.  The verification profile uses a short 60 s
  window.
* ``HOT``: recently read data or data protected by a pre-delete snapshot.
  The window is long and capped at 600 s (ten minutes).

All age comparisons are inclusive at the configured boundary.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

MICROSECONDS_PER_SECOND = 1_000_000
DEFAULT_COLD_WINDOW_SECONDS = 60.0
DEFAULT_HOT_WINDOW_SECONDS = 600.0
MAX_HOT_WINDOW_SECONDS = 600.0
DEFAULT_IDLE_THRESHOLD_SECONDS = 300.0
DEFAULT_HOT_READ_COUNT = 1
DEFAULT_HOT_RECENCY_SECONDS = 300.0
DEFAULT_HEAT_THRESHOLD = 1.0


class Tier(StrEnum):
    COLD = "cold"
    HOT = "hot"


@dataclass(frozen=True, slots=True)
class DeleteObservation:
    """Observations available when a key is deleted."""

    now_us: int
    last_read_us: int | None = None
    last_write_us: int | None = None
    read_count: int = 0
    heat_score: float = 0.0
    snapshot_active: bool = False


@dataclass(frozen=True, slots=True)
class TierPolicy:
    """Validation, classification and purge-gate rules."""

    cold_window_seconds: float = DEFAULT_COLD_WINDOW_SECONDS
    hot_window_seconds: float = DEFAULT_HOT_WINDOW_SECONDS
    idle_threshold_seconds: float = DEFAULT_IDLE_THRESHOLD_SECONDS
    hot_read_count: int = DEFAULT_HOT_READ_COUNT
    hot_recency_seconds: float = DEFAULT_HOT_RECENCY_SECONDS
    hot_heat_threshold: float = DEFAULT_HEAT_THRESHOLD
    max_hot_window_seconds: float = MAX_HOT_WINDOW_SECONDS

    def __post_init__(self) -> None:
        if self.cold_window_seconds < 0:
            raise ValueError("cold_window_seconds must not be negative")
        if self.hot_window_seconds < 0:
            raise ValueError("hot_window_seconds must not be negative")
        if self.idle_threshold_seconds < 0:
            raise ValueError("idle_threshold_seconds must not be negative")
        if self.max_hot_window_seconds < 0:
            raise ValueError("max_hot_window_seconds must not be negative")
        if self.hot_window_seconds > self.max_hot_window_seconds:
            raise ValueError(
                "hot_window_seconds cannot exceed the ten-minute cap "
                f"({self.max_hot_window_seconds}s)"
            )
        if self.cold_window_seconds > self.hot_window_seconds:
            raise ValueError("cold_window_seconds must be <= hot_window_seconds")
        if self.hot_read_count < 0:
            raise ValueError("hot_read_count must not be negative")

    @property
    def cold_window_us(self) -> int:
        return _seconds_to_us(self.cold_window_seconds)

    @property
    def hot_window_us(self) -> int:
        return _seconds_to_us(self.hot_window_seconds)

    @property
    def idle_threshold_us(self) -> int:
        return _seconds_to_us(self.idle_threshold_seconds)

    @property
    def hot_recency_us(self) -> int:
        return _seconds_to_us(self.hot_recency_seconds)

    def window_us(self, tier: Tier | str) -> int:
        tier = Tier(tier)
        return self.cold_window_us if tier is Tier.COLD else self.hot_window_us

    def window_seconds(self, tier: Tier | str) -> float:
        tier = Tier(tier)
        return self.cold_window_seconds if tier is Tier.COLD else self.hot_window_seconds

    def age_us(self, now_us: int, event_at_us: int) -> int:
        return max(0, int(now_us) - int(event_at_us))

    def is_window_elapsed(
        self,
        event_at_us: int,
        now_us: int,
        tier: Tier | str,
    ) -> bool:
        """Return True at and after the inclusive window boundary."""
        return self.age_us(now_us, event_at_us) >= self.window_us(tier)

    def classify(
        self,
        *,
        now_us: int,
        last_read_us: int | None = None,
        last_write_us: int | None = None,
        read_count: int = 0,
        heat_score: float = 0.0,
        snapshot_active: bool = False,
    ) -> Tier:
        """Classify a deletion using snapshot, heat and idle evidence."""
        if snapshot_active:
            return Tier.HOT

        activity_us = last_read_us
        if activity_us is None:
            activity_us = last_write_us

        if activity_us is None:
            return Tier.COLD

        idle_age_us = self.age_us(now_us, activity_us)
        if idle_age_us >= self.idle_threshold_us:
            return Tier.COLD

        recently_read = last_read_us is not None and (
            idle_age_us <= self.hot_recency_us
        )
        if read_count >= self.hot_read_count and recently_read:
            return Tier.HOT
        if heat_score >= self.hot_heat_threshold and recently_read:
            return Tier.HOT

        # A recently written but never-read key has no hotspot or snapshot
        # protection; the short cold window is the safe default.
        return Tier.COLD

    def classify_observation(self, observation: DeleteObservation) -> Tier:
        return self.classify(
            now_us=observation.now_us,
            last_read_us=observation.last_read_us,
            last_write_us=observation.last_write_us,
            read_count=observation.read_count,
            heat_score=observation.heat_score,
            snapshot_active=observation.snapshot_active,
        )

    def purge_allowed(
        self,
        *,
        deleted_at_us: int,
        now_us: int,
        tier: Tier | str,
        active_snapshot_count: int = 0,
        snapshot_pinned: bool = False,
    ) -> bool:
        """Apply both the time gate and the snapshot safety gate."""
        if active_snapshot_count > 0 or snapshot_pinned:
            return False
        return self.is_window_elapsed(deleted_at_us, now_us, tier)

    def next_purge_at_us(self, deleted_at_us: int, tier: Tier | str) -> int:
        return int(deleted_at_us) + self.window_us(tier)

    def as_dict(self) -> dict[str, Any]:
        return {
            "cold_window_seconds": self.cold_window_seconds,
            "hot_window_seconds": self.hot_window_seconds,
            "idle_threshold_seconds": self.idle_threshold_seconds,
            "hot_read_count": self.hot_read_count,
            "hot_recency_seconds": self.hot_recency_seconds,
            "hot_heat_threshold": self.hot_heat_threshold,
            "max_hot_window_seconds": self.max_hot_window_seconds,
        }


def _seconds_to_us(seconds: float) -> int:
    return int(round(float(seconds) * MICROSECONDS_PER_SECOND))
