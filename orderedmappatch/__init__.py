"""Ordered-map incremental patching with atomic, precisely located failures."""

from .errors import (
    PatchConflictError,
    PatchError,
    PatchMissingKeyError,
    PatchRangeError,
    PatchSchemaError,
)
from .ordered_map import OrderedMap
from .patch import apply_patch, patched, validate_patch

__all__ = [
    "OrderedMap",
    "PatchConflictError",
    "PatchError",
    "PatchMissingKeyError",
    "PatchRangeError",
    "PatchSchemaError",
    "apply_patch",
    "patched",
    "validate_patch",
]
