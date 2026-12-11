from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class Priority(int, Enum):
    """Scheduling priority.  Smaller values are selected first."""

    HIGH = 0
    NORMAL = 1
    LOW = 2


class TaskState(str, Enum):
    QUEUED = "queued"
    CLAIMED = "claimed"
    COMPLETED = "completed"
    FAILED = "failed"


class HandoffMode(str, Enum):
    SCALE_OUT = "scale_out"
    DRAIN = "drain"
    CHURN = "churn"


@dataclass(frozen=True)
class ClaimToken:
    """Fencing credential returned by a successful compare-and-set claim."""

    task_id: str
    domain: str
    worker_id: str
    fence: int
    token: str
    claimed_at: float


@dataclass
class Task:
    task_id: str
    priority: Priority
    enqueued_at: float
    payload: Any = None
    phase: str = "default"
    sequence: int = 0
    state: TaskState = TaskState.QUEUED
    owner_domain: str = ""
    fence: int = 0
    claim: ClaimToken | None = None
    claimed_at: float | None = None
    completed_at: float | None = None
    promotion_due_at: float | None = None
    result: Any = None
    error: str | None = None


@dataclass(frozen=True)
class HandoffReport:
    handoff_id: str
    source_domain: str
    target_domain: str
    mode: str
    transferred: int
    duration_s: float
    started_at: float
    finished_at: float
    errors: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "handoff_id": self.handoff_id,
            "source_domain": self.source_domain,
            "target_domain": self.target_domain,
            "mode": self.mode,
            "transferred": self.transferred,
            "duration_s": self.duration_s,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "within_budget": self.duration_s <= 5.0,
            "errors": list(self.errors),
        }
