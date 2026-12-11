"""Exactly-once task handoff between two scheduling domains.

The package is intentionally standard-library only.  The central scheduler
is the linearization point for queue ownership, claim CAS, fencing tokens,
and atomic batch transfers.
"""

from .model import (
    ClaimToken,
    HandoffMode,
    HandoffReport,
    Priority,
    Task,
    TaskState,
)
from .scheduler import HandoffScheduler, StaleClaimError, WorkerPool
from .metrics import percentile, summarize_ms
from .simulation import LowPriorityDeadlineSimulation

__version__ = "1.0.0"

__all__ = [
    "ClaimToken",
    "HandoffMode",
    "HandoffReport",
    "HandoffScheduler",
    "LowPriorityDeadlineSimulation",
    "Priority",
    "StaleClaimError",
    "Task",
    "TaskState",
    "WorkerPool",
    "percentile",
    "summarize_ms",
]
