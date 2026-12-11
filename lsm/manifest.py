"""Manifest (VersionEdit log) with dual-version atomic visibility.

Invariants enforced here:

* Readers always see exactly one fully-applied version: the in-memory
  pointer swap from the previous Version to the next Version is a single
  atomic step under a lock, and each Version is immutable.
* A file add/delete appears exactly once in any snapshot: an edit is
  appended + fsynced to the MANIFEST before the pointer swap, and the
  swap publishes the whole edit at once.
* No deleted-file resurrection: recovery replays the MANIFEST and then
  removes any on-disk SST that the recovered version does not reference.
* Manifest rotation is atomic: the new MANIFEST is written and fsynced,
  then CURRENT is switched via tmp-file + rename, then the old MANIFEST
  is unlinked.
"""

from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass, asdict

CURRENT = "CURRENT"
MANIFEST_PREFIX = "MANIFEST-"
TMP_SUFFIX = ".tmp"
SST_SUFFIX = ".sst"

# Rotate the manifest after this many edits to bound recovery replay time.
ROTATE_AFTER_EDITS = 4096


@dataclass(frozen=True)
class FileMeta:
    number: int
    level: int
    size: int
    smallest: str
    largest: str

    @property
    def filename(self) -> str:
        return f"{self.number:06d}{SST_SUFFIX}"


class VersionEdit:
    __slots__ = ("added", "deleted")

    def __init__(self, added=None, deleted=None):
        self.added: list[FileMeta] = list(added or ())
        self.deleted: list[int] = list(deleted or ())

    def to_json(self) -> str:
        return json.dumps({
            "type": "edit",
            "added": [asdict(f) for f in self.added],
            "deleted": self.deleted,
        })

    @staticmethod
    def from_json(line: str) -> "VersionEdit":
        rec = json.loads(line)
        return VersionEdit(
            added=[FileMeta(**f) for f in rec["added"]],
            deleted=list(rec["deleted"]),
        )


class Version:
    """Immutable set of live files; refcounted while pinned by readers."""

    __slots__ = ("levels", "refs", "_lock")

    def __init__(self, levels=None):
        # levels: tuple[frozenset[FileMeta], ...] indexed by level.
        self.levels = levels if levels is not None else (frozenset(), frozenset())
        self.refs = 0
        self._lock = threading.Lock()

    def apply(self, edit: VersionEdit) -> "Version":
        deleted = set(edit.deleted)
        new_levels = []
        for level, files in enumerate(self.levels):
            kept = {f for f in files if f.number not in deleted}
            kept |= {f for f in edit.added if f.level == level}
            new_levels.append(frozenset(kept))
        for f in edit.added:
            while f.level >= len(new_levels):
                new_levels.append(frozenset())
            if f not in new_levels[f.level]:
                new_levels[f.level] = new_levels[f.level] | {f}
        return Version(tuple(new_levels))

    def files(self):
        for level in self.levels:
            yield from level

    def file_numbers(self) -> set[int]:
        return {f.number for f in self.files()}

    def acquire(self) -> "Version":
        with self._lock:
            self.refs += 1
        return self

    def release(self) -> int:
        with self._lock:
            self.refs -= 1
            return self.refs


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class VersionSet:
    """Owns the MANIFEST and the current/previous version pair."""

    def __init__(self, db_dir: str):
        self.dir = db_dir
        os.makedirs(db_dir, exist_ok=True)
        self._lock = threading.Lock()
        self._current = Version().acquire()
        self._pinned: set[Version] = {self._current}
        self._manifest_path: str | None = None
        self._manifest_fp = None
        self._edits_since_rotation = 0
        self._next_file_number = 1
        self._pending: set[int] = set()  # files written, not yet committed

    # ---------------------------------------------------------- recovery
    def recover(self) -> None:
        current_file = os.path.join(self.dir, CURRENT)
        levels = None
        if os.path.exists(current_file):
            with open(current_file) as fp:
                manifest_name = fp.read().strip()
            self._manifest_path = os.path.join(self.dir, manifest_name)
            levels, max_number, edits = self._replay(self._manifest_path)
            self._next_file_number = max_number + 1
            self._edits_since_rotation = edits
        else:
            self._manifest_path = self._fresh_manifest_path()
            self._write_manifest_snapshot(self._manifest_path, ())
            self._publish_current(os.path.basename(self._manifest_path))
        if levels is None:
            levels = (frozenset(), frozenset())
        self._current = Version(levels).acquire()
        self._pinned.add(self._current)
        self._manifest_fp = open(self._manifest_path, "a", buffering=1)
        self._remove_orphans()

    def _replay(self, path: str):
        levels: list[set[FileMeta]] = [set(), set()]
        max_number = 0
        edits = 0
        with open(path) as fp:
            for line in fp:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                if rec["type"] == "snapshot":
                    levels = [set(), set()]
                    for f in rec["files"]:
                        meta = FileMeta(**f)
                        while meta.level >= len(levels):
                            levels.append(set())
                        levels[meta.level].add(meta)
                        max_number = max(max_number, meta.number)
                    edits = 0
                else:
                    edit = VersionEdit.from_json(line)
                    deleted = set(edit.deleted)
                    for lvl in levels:
                        lvl.difference_update(
                            [f for f in lvl if f.number in deleted])
                    for meta in edit.added:
                        while meta.level >= len(levels):
                            levels.append(set())
                        levels[meta.level].add(meta)
                        max_number = max(max_number, meta.number)
                    edits += 1
        return tuple(frozenset(l) for l in levels), max_number, edits

    def _remove_orphans(self) -> None:
        live = self._current.file_numbers()
        for name in os.listdir(self.dir):
            path = os.path.join(self.dir, name)
            if name.endswith(TMP_SUFFIX):
                os.unlink(path)
            elif name.endswith(SST_SUFFIX):
                number = int(name[: -len(SST_SUFFIX)])
                if number not in live:
                    os.unlink(path)  # never resurrect uncommitted files
            elif name.startswith(MANIFEST_PREFIX) and \
                    path != self._manifest_path:
                os.unlink(path)

    # ----------------------------------------------------------- commit
    def allocate_file_number(self) -> int:
        with self._lock:
            number = self._next_file_number
            self._next_file_number += 1
            self._pending.add(number)
            return number

    def current(self) -> Version:
        with self._lock:
            return self._current

    def acquire_current(self) -> Version:
        with self._lock:
            version = self._current.acquire()
            self._pinned.add(version)
            return version

    def release(self, version: Version) -> None:
        with self._lock:
            if version.release() == 0 and version is not self._current:
                self._pinned.discard(version)
                self._gc_locked()

    def commit(self, edit: VersionEdit) -> Version:
        """Append edit durably, then atomically publish the new version."""
        with self._lock:
            nxt = self._current.apply(edit)
            if self._edits_since_rotation >= ROTATE_AFTER_EDITS:
                self._rotate_locked(nxt)
            else:
                self._manifest_fp.write(edit.to_json() + "\n")
                self._manifest_fp.flush()
                os.fsync(self._manifest_fp.fileno())
                self._edits_since_rotation += 1
            # Atomic dual-version switch: readers see old or new, never a mix.
            previous = self._current
            nxt.acquire()
            self._current = nxt
            self._pinned.add(nxt)
            for meta in edit.added:
                self._pending.discard(meta.number)
            if previous.release() == 0:
                self._pinned.discard(previous)
            self._gc_locked()
            return nxt

    def _rotate_locked(self, version: Version) -> None:
        new_path = self._fresh_manifest_path()
        self._write_manifest_snapshot(new_path, version.files())
        self._publish_current(os.path.basename(new_path))
        old_fp, old_path = self._manifest_fp, self._manifest_path
        self._manifest_fp = open(new_path, "a", buffering=1)
        self._manifest_path = new_path
        self._edits_since_rotation = 0
        if old_fp is not None:
            old_fp.close()
        if old_path and old_path != new_path and os.path.exists(old_path):
            os.unlink(old_path)
        _fsync_dir(self.dir)

    def _fresh_manifest_path(self) -> str:
        return os.path.join(
            self.dir, f"{MANIFEST_PREFIX}{self._next_file_number:06d}")

    def _write_manifest_snapshot(self, path: str, files) -> None:
        tmp = path + TMP_SUFFIX
        with open(tmp, "w") as fp:
            fp.write(json.dumps({
                "type": "snapshot",
                "files": [asdict(f) for f in files],
            }) + "\n")
            fp.flush()
            os.fsync(fp.fileno())
        os.rename(tmp, path)
        _fsync_dir(self.dir)

    def _publish_current(self, manifest_name: str) -> None:
        tmp = os.path.join(self.dir, CURRENT + TMP_SUFFIX)
        with open(tmp, "w") as fp:
            fp.write(manifest_name + "\n")
            fp.flush()
            os.fsync(fp.fileno())
        os.rename(tmp, os.path.join(self.dir, CURRENT))
        _fsync_dir(self.dir)

    # --------------------------------------------------------------- GC
    def _gc_locked(self) -> None:
        live: set[int] = set()
        for version in self._pinned:
            live |= version.file_numbers()
        live |= self._pending
        for name in os.listdir(self.dir):
            if not name.endswith(SST_SUFFIX):
                continue
            number = int(name[: -len(SST_SUFFIX)])
            if number not in live:
                os.unlink(os.path.join(self.dir, name))

    def live_bytes(self) -> int:
        return sum(f.size for f in self._current.files())

    def close(self) -> None:
        with self._lock:
            if self._manifest_fp is not None:
                self._manifest_fp.close()
                self._manifest_fp = None
