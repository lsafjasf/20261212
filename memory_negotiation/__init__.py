"""Dynamic memory-limit negotiation for cooperating task processes.

The package provides a thread-safe quota coordinator, a deterministic load
benchmark, and an optional Linux process adapter.  The core kernel uses
integer byte accounting and an atomic quota transaction so that the global hard
memory ceiling can never be exceeded by a committed negotiation.
"""

from .clock import MonotonicClock, VirtualClock
from .coordinator import MemoryCoordinator
from .errors import (
    InvariantViolation,
    InvalidMemoryRequest,
    MemoryNegotiationError,
    QuotaRejected,
)
from .models import (
    AllocationStatus,
    NegotiationStatus,
    Priority,
    TaskState,
    NegotiationTiming,
)
from .process_adapter import CoordinatorProcessBridge, LinuxProcessAdapter

__version__ = "1.0.0"

__all__ = [
    "MemoryCoordinator",
    "MonotonicClock",
    "VirtualClock",
    "Priority",
    "TaskState",
    "AllocationStatus",
    "NegotiationStatus",
    "NegotiationTiming",
    "LinuxProcessAdapter",
    "CoordinatorProcessBridge",
    "MemoryNegotiationError",
    "InvalidMemoryRequest",
    "QuotaRejected",
    "InvariantViolation",
]
