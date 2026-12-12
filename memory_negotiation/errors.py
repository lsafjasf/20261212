"""Exception types for the memory negotiation kernel."""

from __future__ import annotations


class MemoryNegotiationError(Exception):
    """Base class for all negotiation and accounting errors."""


class InvalidMemoryRequest(MemoryNegotiationError):
    """A request is malformed or violates static configuration."""


class QuotaRejected(MemoryNegotiationError):
    """A memory request could not be granted.

    ``retryable`` is true when future releases or reconciliation may make the
    same request feasible.  Terminal rejections are limited to impossible
    requests such as a single allocation larger than the hard ceiling.
    """

    def __init__(
        self,
        message: str,
        *,
        reason: str = "capacity_unavailable",
        retryable: bool = True,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.retryable = retryable


class InvariantViolation(MemoryNegotiationError):
    """Internal accounting or quota invariant was violated."""
