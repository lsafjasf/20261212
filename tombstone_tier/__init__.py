"""Tiered tombstone expiration storage.

The package implements a real file-backed append-only key-value engine with
CRC-framed records, snapshot pinning, tiered expiration windows and a
background reclamation scheduler.
"""

from .clock import FakeClock, SystemClock
from .engine import Snapshot, TombstoneEngine
from .policy import Tier, TierPolicy
from .scheduler import BackgroundScheduler
from .scenario import ScenarioReport, run_scenario

__all__ = [
    "BackgroundScheduler",
    "FakeClock",
    "ScenarioReport",
    "Snapshot",
    "SystemClock",
    "Tier",
    "TierPolicy",
    "TombstoneEngine",
    "run_scenario",
]

__version__ = "1.0.0"
