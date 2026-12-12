"""Ordered map with versioned entries.

The map keeps values in a dict and the key order in a parallel list.
Each live key carries a monotonically increasing version; deleted keys
leave a tombstone version so stale writers cannot resurrect old data.
"""

from __future__ import annotations

from typing import Any, Dict, Iterator, List, Tuple


class OrderedMap:
    __slots__ = ("_values", "_order", "_versions", "_tombstones")

    def __init__(self, items: Iterator[Tuple[Any, Any]] = ()) -> None:
        self._values: Dict[Any, Any] = {}
        self._order: List[Any] = []
        self._versions: Dict[Any, int] = {}
        self._tombstones: Dict[Any, int] = {}
        for key, value in items:
            self.set_initial(key, value)

    # -- construction helpers ------------------------------------------------
    def set_initial(self, key: Any, value: Any, version: int = 0) -> None:
        """Insert a base entry (used when loading the base map)."""
        if key in self._values:
            raise KeyError(f"duplicate base key: {key!r}")
        self._values[key] = value
        self._order.append(key)
        self._versions[key] = version

    # -- queries ---------------------------------------------------------------
    def __contains__(self, key: Any) -> bool:
        return key in self._values

    def __len__(self) -> int:
        return len(self._order)

    def version_of(self, key: Any) -> int:
        """Current version of a key, including tombstones (absent -> -1)."""
        version = self._versions.get(key)
        if version is not None:
            return version
        return self._tombstones.get(key, -1)

    def items(self) -> Iterator[Tuple[Any, Any]]:
        for key in self._order:
            yield key, self._values[key]

    def keys(self) -> List[Any]:
        return list(self._order)

    def snapshot(self) -> List[Tuple[Any, Any]]:
        return list(self.items())

    # -- mutations (used by the patch applier after validation) ---------------
    def apply_set(self, key: Any, value: Any, version: int) -> None:
        if key in self._values:
            self._values[key] = value
        else:
            self._values[key] = value
            self._order.append(key)
            self._tombstones.pop(key, None)
        self._versions[key] = version

    def apply_del(self, key: Any, version: int) -> None:
        del self._values[key]
        self._order.remove(key)
        del self._versions[key]
        self._tombstones[key] = version

    def apply_move(self, key: Any, index: int) -> None:
        self._order.remove(key)
        self._order.insert(index, key)

    # -- equality ----------------------------------------------------------------
    def __eq__(self, other: object) -> bool:
        if not isinstance(other, OrderedMap):
            return NotImplemented
        return self.snapshot() == other.snapshot()
