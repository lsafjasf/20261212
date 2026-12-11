"""Minimal LSM store on top of the dual-version manifest.

* put/flush/compact publish new versions atomically via VersionSet.commit.
* snapshot() pins a Version; its files can never be unlinked under it.
* get() reads only files listed in the pinned version and verifies each
  file's header number, so wrong-version reads are impossible.
"""
from __future__ import annotations

import os
import threading

from .manifest import FileMeta, SST_SUFFIX, TMP_SUFFIX, VersionEdit, VersionSet
from .sstable import SSTReader, write_sst

MEMTABLE_LIMIT = 1000


class Snapshot:
    __slots__ = ("_vs", "_version", "_released")

    def __init__(self, vs: VersionSet):
        self._vs = vs
        self._version = vs.acquire_current()
        self._released = False

    @property
    def version(self):
        return self._version

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._vs.release(self._version)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()


class LSMStore:
    def __init__(self, db_dir: str, memtable_limit: int = MEMTABLE_LIMIT):
        self.dir = db_dir
        self.vs = VersionSet(db_dir)
        self.vs.recover()
        self._memtable: dict[str, str] = {}
        self._memtable_limit = memtable_limit
        self._lock = threading.Lock()
        self._readers: dict[int, SSTReader] = {}

    # ------------------------------------------------------------ writes
    def put(self, key: str, value: str) -> None:
        with self._lock:
            self._memtable[key] = value
            if len(self._memtable) >= self._memtable_limit:
                self._flush_locked()

    def flush(self) -> None:
        with self._lock:
            if self._memtable:
                self._flush_locked()

    def _flush_locked(self) -> FileMeta:
        items = sorted(self._memtable.items())
        meta = self._write_sst_locked(items, level=0)
        self.vs.commit(VersionEdit(added=[meta]))
        self._memtable = {}
        return meta

    def _write_sst_locked(self, items, level: int) -> FileMeta:
        number = self.vs.allocate_file_number()
        final = os.path.join(self.dir, f"{number:06d}{SST_SUFFIX}")
        tmp = final + TMP_SUFFIX
        size = write_sst(tmp, final, number, items)
        return FileMeta(number=number, level=level, size=size,
                        smallest=items[0][0], largest=items[-1][0])

    # --------------------------------------------------------- compaction
    def compact(self) -> bool:
        """Merge the oldest L0 file with overlapping L1 files, atomically."""
        with self._lock:
            version = self.vs.current()
            if not version.levels[0]:
                return False
            seed = min(version.levels[0], key=lambda f: f.number)
            lo, hi = seed.smallest, seed.largest
            overlapping = []
            rest = list(version.levels[1])
            grew = True
            while grew:  # expand to a fixpoint so L1 stays non-overlapping
                grew = False
                for f in list(rest):
                    if f.smallest <= hi and lo <= f.largest:
                        overlapping.append(f)
                        rest.remove(f)
                        lo, hi = min(lo, f.smallest), max(hi, f.largest)
                        grew = True
            merged: dict[str, str] = {}
            for meta in sorted(overlapping, key=lambda f: f.number):
                merged.update(self._reader(meta).data)
            merged.update(self._reader(seed).data)  # newest wins
            items = sorted(merged.items())
            out = self._write_sst_locked(items, level=1)
            edit = VersionEdit(
                added=[out],
                deleted=[f.number for f in overlapping] + [seed.number],
            )
            self.vs.commit(edit)
            for meta in overlapping:
                self._readers.pop(meta.number, None)
            self._readers.pop(seed.number, None)
            return True

    # ------------------------------------------------------------ reads
    def snapshot(self) -> Snapshot:
        return Snapshot(self.vs)

    def get(self, key: str, snapshot: Snapshot | None = None):
        if key in self._memtable:
            return self._memtable[key]
        version = snapshot.version if snapshot else self.vs.current()
        for meta in sorted(version.levels[0], key=lambda f: -f.number):
            value = self._reader(meta).get(key)
            if value is not None:
                return value
        for level in version.levels[1:]:
            for meta in level:
                if meta.smallest <= key <= meta.largest:
                    value = self._reader(meta).get(key)
                    if value is not None:
                        return value
        return None

    def _reader(self, meta: FileMeta) -> SSTReader:
        reader = self._readers.get(meta.number)
        if reader is None:
            path = os.path.join(self.dir, meta.filename)
            reader = SSTReader(path, expected_number=meta.number)
            self._readers[meta.number] = reader
        return reader

    # ------------------------------------------------------------ misc
    def live_bytes(self) -> int:
        return self.vs.live_bytes()

    def disk_bytes(self) -> int:
        total = 0
        for name in os.listdir(self.dir):
            try:
                total += os.path.getsize(os.path.join(self.dir, name))
            except FileNotFoundError:
                pass  # file was GC'd between listdir and stat
        return total

    def temp_bytes(self) -> int:
        """Bytes in obsolete/in-flight SSTs and tmp files (not metadata)."""
        live = self.vs.current().file_numbers()
        total = 0
        for name in os.listdir(self.dir):
            if name.endswith(TMP_SUFFIX):
                is_temp = True
            elif name.endswith(SST_SUFFIX):
                is_temp = int(name[:-len(SST_SUFFIX)]) not in live
            else:
                is_temp = False
            if is_temp:
                try:
                    total += os.path.getsize(os.path.join(self.dir, name))
                except FileNotFoundError:
                    pass
        return total

    def close(self) -> None:
        self.flush()
        self.vs.close()
