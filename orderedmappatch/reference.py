"""Naive reference implementation.

Deliberately simple (and slow): it deep-copies the base state and
replays each operation against plain lists/dicts with no shadow
validation. Used by the acceptance harness as the correctness oracle
and as the throughput baseline.
"""

from __future__ import annotations

from typing import Any, Dict, List, Sequence, Tuple


def reference_apply(
    base: List[Tuple[Any, Any]],
    base_versions: Dict[Any, int],
    patch: Sequence[Dict[str, Any]],
) -> List[Tuple[Any, Any]]:
    order: List[Any] = [key for key, _ in base]
    values: Dict[Any, Any] = dict(base)
    versions: Dict[Any, int] = dict(base_versions)
    tombstones: Dict[Any, int] = {}

    for op in patch:
        kind = op["op"]
        key = op["key"]
        if kind == "move":
            order.remove(key)
            order.insert(op["index"], key)
            continue
        version = op["version"]
        current = versions.get(key, tombstones.get(key, -1))
        if version <= current:
            raise ValueError(f"stale version for {key!r}")
        if kind == "set":
            if key not in values:
                order.append(key)
                tombstones.pop(key, None)
            values[key] = op["value"]
            versions[key] = version
        elif kind == "del":
            del values[key]
            order.remove(key)
            del versions[key]
            tombstones[key] = version
        else:  # pragma: no cover - defensive
            raise ValueError(f"unknown op {kind!r}")
    return [(key, values[key]) for key in order]
