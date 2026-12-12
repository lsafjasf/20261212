"""Immutable domain records and policy enums."""

from __future__ import annotations

import enum
from dataclasses import dataclass, field

MiB = 1024 * 1024
GiB = 1024 * MiB


class Priority(enum.IntEnum):
    """Higher numeric values receive reclaim precedence."""

    IDLE = 0
    LOW = 20
    NORMAL = 50
    HIGH = 80
    CRITICAL = 100


class TaskState(str, enum.Enum):
    ACTIVE = "active"
    PAUSED = "paused"
    COMPLETED = "completed"


class AllocationStatus(str, enum.Enum):
    ACTIVE = "active"
    CHECKPOINTED = "checkpointed"
    RESTORED = "restored"
    RELEASED = "released"


class NegotiationStatus(str, enum.Enum):
    COMMITTED = "committed"
    QUEUED = "queued"
    REJECTED = "rejected"


@dataclass(frozen=True)
class Allocation:
    id: str
    task_id: str
    bytes: int
    status: AllocationStatus
    created_seq: int
    checkpoint_id: str | None = None
    restored_from: str | None = None


@dataclass(frozen=True)
class Checkpoint:
    id: str
    task_id: str
    allocation_ids: tuple[str, ...]
    bytes: int
    created_at: float
    restored_at: float | None = None


@dataclass
class Task:
    id: str
    priority: Priority
    limit_bytes: int
    max_limit_bytes: int
    state: TaskState
    confirmed: bool
    created_at: float
    updated_at: float = 0.0
    generation: int = 0
    preemptible: bool = True
    pause_budget_seconds: float = 30.0
    pause_count: int = 0
    total_paused_seconds: float = 0.0
    max_pause_seconds: float = 0.0
    paused_at: float | None = None
    pause_deadline: float | None = None
    checkpoint_ids: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class NegotiationTiming:
    """Conservative protocol timing used by deterministic benchmarks."""

    round_trip_seconds: float = 0.05
    commit_seconds: float = 0.005
    checkpoint_bytes_per_second: int = GiB

    def estimate(self, rounds: int, checkpoint_bytes: int) -> float:
        checkpoint_seconds = checkpoint_bytes / float(
            max(1, self.checkpoint_bytes_per_second)
        )
        return self.round_trip_seconds * max(1, rounds) + self.commit_seconds + checkpoint_seconds


@dataclass(frozen=True)
class NegotiationResult:
    request_id: str
    task_id: str
    status: NegotiationStatus
    old_limit_bytes: int
    new_limit_bytes: int
    target_limit_bytes: int
    convergence_seconds: float = 0.0
    wall_seconds: float = 0.0
    free_grant_bytes: int = 0
    transfer_bytes: int = 0
    checkpoint_bytes: int = 0
    preempted_tasks: tuple[str, ...] = ()
    rounds: int = 1
    reason: str | None = None
    queued_position: int | None = None


@dataclass(frozen=True)
class AllocationResult:
    request_id: str
    task_id: str
    granted_bytes: int
    status: str
    allocation_id: str | None
    limit_bytes: int
    negotiation: NegotiationResult | None = None
    reason: str | None = None


@dataclass(frozen=True)
class RestoreResult:
    checkpoint_id: str
    task_id: str
    restored_bytes: int
    allocation_ids: tuple[str, ...]
    negotiation: NegotiationResult | None = None
