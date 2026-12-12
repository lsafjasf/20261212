"""Incremental patch validation and atomic application.

Patch format: a list of operations, each a dict:
    {"op": "set",  "key": k, "value": v, "version": int}
    {"op": "del",  "key": k, "version": int}
    {"op": "move", "key": k, "index": int}

Semantics:
  * Operations apply in patch order.
  * Versions per key must strictly increase across the base map and the
    whole patch (tombstones included), so interleaved multi-version
    writes to the same key can never mix stale values or stale order.
  * "set" on a live key updates the value in place (position kept);
    "set" on an absent/deleted key re-inserts it at the end.
  * "del" removes the key and leaves a tombstone version.
  * "move" repositions a live key to an absolute index.

Application is atomic: the patch is fully validated against a shadow
state first; the target map is mutated only after every operation has
been proven applicable. A failed patch commits zero mutations.
"""

from __future__ import annotations

from typing import Any, Dict, List, Sequence, Tuple

from .errors import (
    PatchConflictError,
    PatchError,
    PatchMissingKeyError,
    PatchRangeError,
    PatchSchemaError,
)
from .ordered_map import OrderedMap

_SET = "set"
_DEL = "del"
_MOVE = "move"
_KNOWN_OPS = (_SET, _DEL, _MOVE)

# Normalized op tuples produced by validation.
_NormOp = Tuple[str, Any, Any, int]


def _normalize(op: Any, index: int) -> _NormOp:
    if not isinstance(op, dict):
        raise PatchSchemaError(index, "op_not_a_mapping", detail=type(op).__name__)
    kind = op.get("op")
    if kind not in _KNOWN_OPS:
        raise PatchSchemaError(index, "unknown_op", detail=repr(kind))
    if "key" not in op:
        raise PatchSchemaError(index, "missing_key_field")
    key = op["key"]

    if kind == _MOVE:
        target = op.get("index")
        if not isinstance(target, int) or isinstance(target, bool):
            raise PatchSchemaError(index, "move_index_not_int", key=key)
        return (_MOVE, key, target, -1)

    version = op.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or version < 0:
        raise PatchSchemaError(index, "bad_version", key=key, detail=repr(version))
    if kind == _SET:
        if "value" not in op:
            raise PatchSchemaError(index, "missing_value_field", key=key)
        return (_SET, key, op["value"], version)
    return (_DEL, key, None, version)


def validate_patch(ordered_map: OrderedMap, patch: Sequence[Any]) -> List[_NormOp]:
    """Validate the whole patch against a shadow of the map.

    Returns the normalized operations on success; raises PatchError
    (with the exact op index) on the first failure. The map is never
    mutated here.

    The shadow state is a delta over the live map (only keys touched by
    the patch are tracked), so validation temp space is O(patch keys),
    not O(map size). Move validity depends only on key liveness and the
    current map size, both tracked incrementally.
    """
    if not isinstance(patch, Sequence) or isinstance(patch, (str, bytes)):
        raise PatchSchemaError(-1, "patch_not_a_sequence")

    base_values = ordered_map._values
    base_versions = ordered_map._versions
    base_tombstones = ordered_map._tombstones
    # key -> [is_live, last_version] for keys touched by this patch.
    delta: Dict[Any, list] = {}
    size = len(ordered_map._order)

    normalized: List[_NormOp] = []
    for index, raw in enumerate(patch):
        op = _normalize(raw, index)
        kind, key, payload, version = op
        entry = delta.get(key)
        live = entry[0] if entry is not None else key in base_values

        if kind == _MOVE:
            if not live:
                raise PatchMissingKeyError(index, "move_of_missing_key", key=key)
            if not 0 <= payload < size:
                raise PatchRangeError(
                    index,
                    "move_index_out_of_range",
                    key=key,
                    detail=f"index={payload} size={size}",
                )
        else:
            if entry is not None:
                current = entry[1]
            else:
                base_version = base_versions.get(key)
                current = (
                    base_version
                    if base_version is not None
                    else base_tombstones.get(key, -1)
                )
            if version <= current:
                raise PatchConflictError(
                    index,
                    "stale_version",
                    key=key,
                    detail=f"version={version} current={current}",
                )
            if kind == _DEL:
                if not live:
                    raise PatchMissingKeyError(index, "del_of_missing_key", key=key)
                delta[key] = [False, version]
                size -= 1
            else:
                if not live:
                    size += 1
                delta[key] = [True, version]
        normalized.append(op)
    return normalized


def apply_patch(ordered_map: OrderedMap, patch: Sequence[Any]) -> OrderedMap:
    """Atomically apply a validated patch to the map, in place."""
    normalized = validate_patch(ordered_map, patch)
    for kind, key, payload, version in normalized:
        if kind == _SET:
            ordered_map.apply_set(key, payload, version)
        elif kind == _DEL:
            ordered_map.apply_del(key, version)
        else:
            ordered_map.apply_move(key, payload)
    return ordered_map


def patched(ordered_map: OrderedMap, patch: Sequence[Any]) -> OrderedMap:
    """Return a new map with the patch applied; the input is untouched."""
    clone = OrderedMap()
    clone._values = dict(ordered_map._values)
    clone._order = list(ordered_map._order)
    clone._versions = dict(ordered_map._versions)
    clone._tombstones = dict(ordered_map._tombstones)
    return apply_patch(clone, patch)
