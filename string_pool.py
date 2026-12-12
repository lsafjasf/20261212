"""String pool with duplicates, cross-references and partial resolution.

Reference syntax inside entry text:
    ${id}    -> replaced by the resolved text of entry ``id``
    $${      -> literal "${" (escape, keeps legal text 100% restorable)

Guarantees:
    * duplicate contents are allowed; every id stays independently addressable
    * healthy entries (no missing deps, no cycles) resolve standalone
    * dangling references are identified with 100% recall
    * legal text round-trips 100%
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

_TOKEN_RE = re.compile(r"(\$\$\{)|\$\{([A-Za-z0-9_.\-]+)\}")

PLACEHOLDER = "\x00DANGLING:{}\x00"


class StringPoolError(Exception):
    """Base error for the string pool."""


class DanglingReferenceError(StringPoolError):
    """Raised when resolving an entry whose dependency is missing."""

    def __init__(self, entry_id: str, missing: list[str]):
        self.entry_id = entry_id
        self.missing = sorted(missing)
        super().__init__(
            f"entry {entry_id!r} has dangling references: {self.missing}"
        )


class CycleError(StringPoolError):
    """Raised when entries reference each other in a cycle."""

    def __init__(self, path: list[str]):
        self.path = list(path)
        super().__init__("reference cycle: " + " -> ".join(path))


@dataclass
class _Entry:
    text: str
    refs: list[str] = field(default_factory=list)


def _parse_refs(text: str) -> list[str]:
    """Extract referenced ids from raw text (escape-aware)."""
    refs: list[str] = []
    for match in _TOKEN_RE.finditer(text):
        if match.group(2) is not None:
            refs.append(match.group(2))
    return refs


class StringPool:
    """A pool of named strings supporting ${id} cross-references."""

    def __init__(self) -> None:
        self._entries: dict[str, _Entry] = {}
        self._resolved: dict[str, str] = {}
        self.conflicts: list[str] = []

    def add(self, entry_id: str, text: str) -> None:
        """Add one entry. Duplicate ids are recorded as conflicts (last wins)."""
        if entry_id in self._entries:
            self.conflicts.append(entry_id)
        self._entries[entry_id] = _Entry(text=text, refs=_parse_refs(text))
        self._resolved.pop(entry_id, None)

    def load(self, items) -> None:
        """Bulk-load from a mapping or an iterable of (id, text) pairs."""
        pairs = items.items() if hasattr(items, "items") else items
        for entry_id, text in pairs:
            self.add(entry_id, text)

    def __len__(self) -> int:
        return len(self._entries)

    def __contains__(self, entry_id: str) -> bool:
        return entry_id in self._entries

    def resolve(self, entry_id: str) -> str:
        """Fully resolve an entry. Raises on missing deps or cycles."""
        if entry_id not in self._entries:
            raise DanglingReferenceError(entry_id, [entry_id])
        return self._resolve(entry_id, [])

    def _resolve(self, entry_id: str, stack: list[str]) -> str:
        cached = self._resolved.get(entry_id)
        if cached is not None:
            return cached
        if entry_id in stack:
            raise CycleError(stack[stack.index(entry_id):] + [entry_id])
        entry = self._entries.get(entry_id)
        if entry is None:
            raise DanglingReferenceError(stack[-1] if stack else entry_id,
                                         [entry_id])
        stack.append(entry_id)
        missing: list[str] = []
        parts: list[str] = []
        cursor = 0
        for match in _TOKEN_RE.finditer(entry.text):
            parts.append(entry.text[cursor:match.start()])
            if match.group(1):  # escaped literal "$${"
                parts.append("${")
            else:
                ref = match.group(2)
                if ref not in self._entries:
                    missing.append(ref)
                    parts.append(PLACEHOLDER.format(ref))
                else:
                    parts.append(self._resolve(ref, stack))
            cursor = match.end()
        parts.append(entry.text[cursor:])
        stack.pop()
        if missing:
            raise DanglingReferenceError(entry_id, missing)
        resolved = "".join(parts)
        self._resolved[entry_id] = resolved
        return resolved

    def resolve_partial(self, entry_id: str) -> tuple[str, list[str]]:
        """Resolve what can be resolved; keep placeholders for missing roots.

        Returns (text, missing_ids). Never raises for dangling references;
        cycles still raise CycleError.
        """
        if entry_id not in self._entries:
            return PLACEHOLDER.format(entry_id), [entry_id]
        if self.is_healthy(entry_id):
            return self._resolve(entry_id, []), []
        missing: set[str] = set()
        return self._partial(entry_id, set(), missing), sorted(missing)

    def _partial(self, entry_id: str, seen: set[str],
                 missing: set[str]) -> str:
        cached = self._resolved.get(entry_id)
        if cached is not None:
            return cached
        if entry_id in seen:
            raise CycleError([entry_id])
        seen.add(entry_id)
        entry = self._entries[entry_id]
        parts: list[str] = []
        cursor = 0
        for match in _TOKEN_RE.finditer(entry.text):
            parts.append(entry.text[cursor:match.start()])
            if match.group(1):
                parts.append("${")
            else:
                ref = match.group(2)
                if ref not in self._entries:
                    missing.add(ref)
                    parts.append(PLACEHOLDER.format(ref))
                else:
                    parts.append(self._partial(ref, seen, missing))
            cursor = match.end()
        parts.append(entry.text[cursor:])
        seen.discard(entry_id)
        return "".join(parts)

    def missing_refs(self, entry_id: str) -> list[str]:
        """Direct references of one entry that point to non-existent ids."""
        entry = self._entries.get(entry_id)
        if entry is None:
            return [entry_id]
        return sorted({r for r in entry.refs if r not in self._entries})

    def dangling_references(self) -> dict[str, list[str]]:
        """Map every entry id to its direct dangling reference ids."""
        return {
            eid: missing
            for eid in self._entries
            if (missing := self.missing_refs(eid))
        }

    def is_healthy(self, entry_id: str) -> bool:
        """True when the entry resolves standalone (no missing deps/cycles)."""
        try:
            self.resolve(entry_id)
        except StringPoolError:
            return False
        return True

    def healthy_ids(self) -> list[str]:
        """All entry ids that are independently readable."""
        return sorted(eid for eid in self._entries if self.is_healthy(eid))

    def report(self) -> dict:
        """Summary: counts, dangling map, conflicts and healthy ids."""
        dangling = self.dangling_references()
        return {
            "total": len(self._entries),
            "conflicts": sorted(set(self.conflicts)),
            "dangling": dangling,
            "dangling_count": sum(len(v) for v in dangling.values()),
            "healthy": self.healthy_ids(),
        }
