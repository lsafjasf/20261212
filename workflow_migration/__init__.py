"""Online migration of workflow run directories between coordination stores.

The package implements the generation-routing protocol described in
``docs/DESIGN.md``.  The in-memory stores stand in for the legacy and the
new coordination storage; production adapters only have to provide the same
conditional-write and fencing primitives.
"""

from .model import (
    Fence,
    Generation,
    Route,
    RouteRegistry,
    RunRecord,
    StepRecord,
    StaleGenerationError,
)
from .store import CoordinatorStore, Lease
from .router import Phase, Router
from .worker import EffectRegistry, StepWorker
from .migrator import MigrationConfig, Migrator

__all__ = [
    "Fence",
    "Generation",
    "Lease",
    "Route",
    "RouteRegistry",
    "RunRecord",
    "StepRecord",
    "StaleGenerationError",
    "Phase",
    "CoordinatorStore",
    "Lease",
    "Router",
    "StepWorker",
    "EffectRegistry",
    "Migrator",
    "MigrationConfig",
]
