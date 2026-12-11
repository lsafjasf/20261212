from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class WaiterStatus(str, Enum):
    QUEUED = "queued"
    GRANTED = "granted"
    RELEASED = "released"
    CANCELLED = "cancelled"


class AuditEventKind(str, Enum):
    ENQUEUE = "enqueue"
    GRANT = "grant"
    RELEASE = "release"
    CANCEL = "cancel"
    PREPARE = "prepare"
    FENCE = "fence"
    SWITCH = "switch"
    ABORT = "abort"


@dataclass(frozen=True, slots=True)
class WaiterHandle:
    waiter_id: str
    request_id: str
    holder: str
    permits: int
    enqueue_seq: int
    admitted_generation: int
    origin_cluster: str


@dataclass(frozen=True, slots=True)
class Grant:
    lease_id: str
    request_id: str
    waiter_id: str
    holder: str
    permits: int
    generation: int
    fence_token: int
    cluster_id: str
    grant_seq: int


@dataclass(frozen=True, slots=True)
class AuditEvent:
    seq: int
    kind: AuditEventKind
    cluster_id: str
    generation: int
    fence_token: int
    permits: int = 0
    used_permits: int = 0
    lease_id: str = ""
    waiter_id: str = ""
    request_id: str = ""
    holder: str = ""
    cutover_id: str = ""


class SemaphoreError(RuntimeError):
    """Base error for the semaphore reference implementation."""


class StaleFenceError(SemaphoreError):
    """A mutating operation used a route generation or fence that is obsolete."""


class UnknownClusterError(SemaphoreError):
    """A coordinator does not belong to the shared lease view."""


class InvalidPermitCountError(SemaphoreError):
    """Permit counts must be positive and fit the configured capacity."""
