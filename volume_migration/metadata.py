"""Bounded temporary metadata journal and snapshot accounting."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from volume_migration.errors import BudgetExceeded
from volume_migration.model import LIMITS


@dataclass(slots=True)
class MetadataStore:
    """Append-only journal plus atomically replaced JSON snapshots.

    The limit is enforced on bytes actually persisted under ``root``.  The
    reference scale run also reports canonical in-memory encoding size so the
    128 MiB budget can be reviewed without relying on Python object overhead.
    """

    root: Path | None = None
    limit_bytes: int = LIMITS["metadata_bytes"]
    event_count: int = 0
    journal_bytes: int = 0
    snapshot_bytes: int = 0
    _journal_handle: Any = None

    def __post_init__(self) -> None:
        if self.root is not None:
            self.root = Path(self.root)
            self.root.mkdir(parents=True, exist_ok=True)
            journal_path = self.root / "migration-journal.jsonl"
            self._journal_handle = journal_path.open("ab", buffering=0)

    def append_event(self, event: dict[str, Any]) -> int:
        line = (
            json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        self.event_count += 1
        self.journal_bytes += len(line)
        if self._journal_handle is not None:
            self._journal_handle.write(line)
        self._ensure_budget()
        return len(line)

    def write_json_snapshot(self, name: str, payload: Any) -> int:
        data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        self.snapshot_bytes += len(data)
        if self.root is not None:
            final_path = self.root / name
            temp_path = self.root / f".{name}.tmp-{os.getpid()}"
            temp_path.write_bytes(data)
            os.replace(temp_path, final_path)
        self._ensure_budget()
        return len(data)

    def persisted_bytes(self) -> int:
        if self.root is None:
            return self.journal_bytes + self.snapshot_bytes
        total = 0
        for path in self.root.rglob("*"):
            if path.is_file():
                total += path.stat().st_size
        return total

    def close(self) -> None:
        if self._journal_handle is not None:
            self._journal_handle.flush()
            os.fsync(self._journal_handle.fileno())
            self._journal_handle.close()
            self._journal_handle = None

    def _ensure_budget(self) -> None:
        used = self.persisted_bytes() if self.root is not None else (
            self.journal_bytes + self.snapshot_bytes
        )
        if used > self.limit_bytes:
            raise BudgetExceeded(
                f"temporary metadata {used} bytes exceeds {self.limit_bytes}"
            )
