"""Domain errors for volume migration."""

from __future__ import annotations


class VolumeMigrationError(RuntimeError):
    """Base class for all migration failures."""


class MappingError(VolumeMigrationError):
    """A mapping snapshot violates the single-plane/unique-key invariant."""


class MappingConflict(VolumeMigrationError):
    """An optimistic CAS or monotonic generation check failed."""


class MountNotFound(VolumeMigrationError):
    """The requested volume is not registered in the catalog."""


class ChecksumMismatch(VolumeMigrationError):
    """Copied directory content does not match the source digest."""


class BudgetExceeded(VolumeMigrationError):
    """A time or metadata budget would be violated."""


class WriteGuardViolation(VolumeMigrationError):
    """A write would touch a fenced or superseded orchestration plane."""


class StaleGeneration(VolumeMigrationError):
    """A node reload attempted to apply an old mapping generation."""
