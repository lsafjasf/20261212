"""Error types for ordered-map incremental patching.

Every failure raised during patch validation carries the exact operation
index (and key, when available) so callers can localize the fault with
100% accuracy.
"""

from __future__ import annotations

from typing import Any, Optional


class PatchError(Exception):
    """A single, precisely located patch failure.

    Attributes:
        op_index: 0-based index of the offending operation in the patch.
        key: the key involved in the failure, if applicable.
        reason: machine-readable reason code.
    """

    def __init__(
        self,
        op_index: int,
        reason: str,
        key: Optional[Any] = None,
        detail: str = "",
    ) -> None:
        self.op_index = op_index
        self.key = key
        self.reason = reason
        self.detail = detail
        message = f"op[{op_index}]"
        if key is not None:
            message += f" key={key!r}"
        message += f": {reason}"
        if detail:
            message += f" ({detail})"
        super().__init__(message)


class PatchSchemaError(PatchError):
    """The operation is malformed (unknown op, missing/invalid fields)."""


class PatchConflictError(PatchError):
    """Version conflict: a stale/duplicate version for a key."""


class PatchMissingKeyError(PatchError):
    """The operation targets a key that does not exist at that point."""


class PatchRangeError(PatchError):
    """A move target index is out of range."""
