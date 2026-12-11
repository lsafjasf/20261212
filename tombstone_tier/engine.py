"""File-backed tiered tombstone engine."""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from .clock import Clock, SystemClock
from .frames import (
    FLAG_SNAPSHOT_PROTECTED,
    FLAG_TIER_HOT,
    KIND_DELETE,
    KIND_PUT,
    decode_frame_bytes,
    encode_frame,
    iter_segment_frames,
)
from .metrics import GCStats
from .policy import Tier, TierPolicy
from .segments import Segment, SegmentEntry, SegmentManager

DEFAULT_SEGMENT_MAX_BYTES = 16 * 1024 * 1024


class EngineError(RuntimeError):
    """Base engine error."""


class SnapshotExpiredError(EngineError):
    """A snapshot references a segment that is no longer available."""


@dataclass(frozen=True, slots=True)
class RecordLocation:
    segment_id: int
    offset: int
    size: int
    sequence: int
    kind: int
    timestamp_us: int
    flags: int = 0


@dataclass(frozen=True, slots=True)
class TombstoneState:
    key: bytes
    deleted_at_us: int
    tier: Tier
    window_us: int
    location: RecordLocation
    snapshot_protected: bool = False


@dataclass(slots=True)
class ReadHeat:
    last_read_us: int | None = None
    last_write_us: int | None = None
    read_count: int = 0
    heat_score: float = 0.0

    def record_read(self, now_us: int) -> None:
        self.last_read_us = int(now_us)
        self.read_count += 1
        self.heat_score += 1.0


@dataclass(frozen=True, slots=True)
class DeleteResult:
    key: bytes
    deleted: bool
    tier: Tier | None
    window_us: int | None
    sequence: int | None
    offset: int | None


class Snapshot:
    """Immutable point-in-time view backed by pinned segment frames."""

    def __init__(
        self,
        engine: "TombstoneEngine",
        snapshot_id: int,
        created_at_us: int,
        view: dict[bytes, RecordLocation],
    ) -> None:
        self._engine = engine
        self.snapshot_id = snapshot_id
        self.created_at_us = created_at_us
        self.view: dict[bytes, RecordLocation] = dict(view)
        self.pinned_segments: set[int] = {
            location.segment_id for location in self.view.values()
        }
        self._closed = False

    def get(self, key: bytes | str) -> bytes | None:
        if self._closed:
            raise SnapshotExpiredError("snapshot has been released")
        return self._engine._snapshot_get(self, key)

    def contains(self, key: bytes | str) -> bool:
        return self._key_bytes(key) in self.view

    @staticmethod
    def _key_bytes(key: bytes | str) -> bytes:
        if isinstance(key, str):
            return key.encode("utf-8")
        return bytes(key)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._engine._release_snapshot(self.snapshot_id)

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"Snapshot(id={self.snapshot_id}, keys={len(self.view)})"


class TombstoneEngine:
    """Append-only KV engine with tiered tombstone reclamation."""

    def __init__(
        self,
        path: str | Path,
        *,
        clock: Clock | None = None,
        policy: TierPolicy | None = None,
        segment_max_bytes: int = DEFAULT_SEGMENT_MAX_BYTES,
    ) -> None:
        self.root = Path(path)
        self.root.mkdir(parents=True, exist_ok=True)
        self.clock: Clock = clock or SystemClock()
        self.policy = policy or TierPolicy()
        self.segment_max_bytes = int(segment_max_bytes)
        self.manager = SegmentManager(self.root)
        self._lock = threading.RLock()
        self._segments: dict[int, Segment] = {}
        self._active_id: int | None = None
        self._next_sequence = 0
        self._index: dict[bytes, RecordLocation] = {}
        self._tombstones: dict[bytes, TombstoneState] = {}
        self._heat: dict[bytes, ReadHeat] = {}
        self._snapshots: dict[int, Snapshot] = {}
        self._snapshot_seq = 0
        self.gc_stats = GCStats()
        self._recover()

    @staticmethod
    def key_bytes(key: bytes | str) -> bytes:
        if isinstance(key, str):
            return key.encode("utf-8")
        if isinstance(key, bytearray):
            return bytes(key)
        if isinstance(key, bytes):
            return key
        raise TypeError(f"key must be bytes or str, got {type(key).__name__}")

    def now_us(self) -> int:
        return int(self.clock.now_us())

    def _recover(self) -> None:
        for segment_id in self.manager.list_ids():
            segment = self.manager.open_existing(segment_id)
            for frame in iter_segment_frames(segment.read_fd, segment.size):
                self._next_sequence = max(self._next_sequence, frame.sequence)
                segment.entries.append(
                    SegmentEntry(
                        offset=frame.offset,
                        size=frame.size,
                        sequence=frame.sequence,
                        kind=frame.kind,
                        flags=frame.flags,
                        key=frame.key,
                        timestamp_us=frame.timestamp_us,
                    )
                )
                location = RecordLocation(
                    segment_id=segment_id,
                    offset=frame.offset,
                    size=frame.size,
                    sequence=frame.sequence,
                    kind=frame.kind,
                    timestamp_us=frame.timestamp_us,
                    flags=frame.flags,
                )
                if frame.kind == KIND_PUT:
                    self._index[frame.key] = location
                    heat = self._heat.setdefault(frame.key, ReadHeat())
                    heat.last_write_us = frame.timestamp_us
                elif frame.kind == KIND_DELETE:
                    tier = Tier.HOT if frame.flags & FLAG_TIER_HOT else Tier.COLD
                    self._index[frame.key] = location
                    self._tombstones[frame.key] = TombstoneState(
                        key=frame.key,
                        deleted_at_us=frame.timestamp_us,
                        tier=tier,
                        window_us=self.policy.window_us(tier),
                        location=location,
                        snapshot_protected=bool(frame.flags & FLAG_SNAPSHOT_PROTECTED),
                    )
            self._segments[segment_id] = segment

        ids = sorted(self._segments)
        if ids:
            self._active_id = ids[-1]
            self._segments[self._active_id].open_writer()

    def _rotate_locked(self) -> int:
        if self._active_id is not None:
            current = self._segments.get(self._active_id)
            if current is not None:
                current.seal_writer()
        segment = self.manager.create()
        self._segments[segment.segment_id] = segment
        self._active_id = segment.segment_id
        return segment.segment_id

    def rotate_segment(self) -> int:
        """Seal the active segment and create a new one."""
        with self._lock:
            return self._rotate_locked()

    def _active_segment_locked(self, frame_size: int = 0) -> Segment:
        active = self._segments.get(self._active_id) if self._active_id is not None else None
        if active is None:
            segment_id = self._rotate_locked()
            return self._segments[segment_id]
        if (
            frame_size > 0
            and active.size > 0
            and active.size + frame_size > self.segment_max_bytes
        ):
            segment_id = self._rotate_locked()
            return self._segments[segment_id]
        return active

    def disk_bytes(self) -> int:
        return self.manager.disk_bytes()

    def segment_ids(self) -> list[int]:
        with self._lock:
            return sorted(self._segments)

    def snapshot_count(self) -> int:
        with self._lock:
            return len(self._snapshots)

    def close(self) -> None:
        with self._lock:
            for segment in self._segments.values():
                segment.close()
            self._segments.clear()
            self._active_id = None
            self._snapshots.clear()

    def put(self, key: bytes | str, value: bytes | str | bytearray) -> RecordLocation:
        key_bytes = self.key_bytes(key)
        value_bytes = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        now_us = self.now_us()
        with self._lock:
            sequence = self._next_sequence + 1
            self._next_sequence = sequence
            frame_bytes = encode_frame(
                kind=KIND_PUT,
                key=key_bytes,
                value=value_bytes,
                timestamp_us=now_us,
                sequence=sequence,
            )
            parsed = decode_frame_bytes(frame_bytes)
            segment = self._active_segment_locked(len(frame_bytes))
            entry = segment.append_frame(frame_bytes, parsed)
            location = RecordLocation(
                segment_id=segment.segment_id,
                offset=entry.offset,
                size=entry.size,
                sequence=sequence,
                kind=KIND_PUT,
                timestamp_us=now_us,
            )
            self._index[key_bytes] = location
            heat = self._heat.setdefault(key_bytes, ReadHeat())
            heat.last_write_us = now_us
            return location

    def get(self, key: bytes | str, *, track_read: bool = True) -> bytes | None:
        key_bytes = self.key_bytes(key)
        with self._lock:
            location = self._index.get(key_bytes)
            if location is None:
                return None
            segment = self._segments.get(location.segment_id)
            if segment is None:
                raise EngineError(f"segment {location.segment_id} is missing for key")
            frame = segment.read_at(location.offset, location.size)
            if frame.kind == KIND_DELETE:
                return None
            if frame.key != key_bytes:
                raise EngineError("frame key does not match index location")
            if track_read:
                heat = self._heat.setdefault(key_bytes, ReadHeat())
                heat.record_read(self.now_us())
            return frame.value

    def read_heat(self, key: bytes | str) -> ReadHeat | None:
        key_bytes = self.key_bytes(key)
        with self._lock:
            heat = self._heat.get(key_bytes)
            return None if heat is None else ReadHeat(
                last_read_us=heat.last_read_us,
                last_write_us=heat.last_write_us,
                read_count=heat.read_count,
                heat_score=heat.heat_score,
            )

    def delete(self, key: bytes | str) -> DeleteResult:
        key_bytes = self.key_bytes(key)
        now_us = self.now_us()
        with self._lock:
            existing = self._index.get(key_bytes)
            if existing is None:
                return DeleteResult(key_bytes, False, None, None, None, None)
            if existing.kind == KIND_DELETE:
                tombstone = self._tombstones.get(key_bytes)
                tier = tombstone.tier if tombstone is not None else Tier.COLD
                window_us = tombstone.window_us if tombstone is not None else self.policy.window_us(tier)
                return DeleteResult(
                    key_bytes,
                    True,
                    tier,
                    window_us,
                    existing.sequence,
                    existing.offset,
                )

            snapshot_protected = self._snapshot_has_live_key_locked(key_bytes)
            heat = self._heat.get(key_bytes)
            tier = self.policy.classify(
                now_us=now_us,
                last_read_us=heat.last_read_us if heat is not None else None,
                last_write_us=heat.last_write_us if heat is not None else None,
                read_count=heat.read_count if heat is not None else 0,
                heat_score=heat.heat_score if heat is not None else 0.0,
                snapshot_active=snapshot_protected,
            )
            flags = 0
            if tier is Tier.HOT:
                flags |= FLAG_TIER_HOT
            if snapshot_protected:
                flags |= FLAG_SNAPSHOT_PROTECTED

            sequence = self._next_sequence + 1
            self._next_sequence = sequence
            frame_bytes = encode_frame(
                kind=KIND_DELETE,
                key=key_bytes,
                value=b"",
                timestamp_us=now_us,
                sequence=sequence,
                flags=flags,
            )
            parsed = decode_frame_bytes(frame_bytes)
            segment = self._active_segment_locked(len(frame_bytes))
            entry = segment.append_frame(frame_bytes, parsed)
            location = RecordLocation(
                segment_id=segment.segment_id,
                offset=entry.offset,
                size=entry.size,
                sequence=sequence,
                kind=KIND_DELETE,
                timestamp_us=now_us,
                flags=flags,
            )
            self._index[key_bytes] = location
            self._tombstones[key_bytes] = TombstoneState(
                key=key_bytes,
                deleted_at_us=now_us,
                tier=tier,
                window_us=self.policy.window_us(tier),
                location=location,
                snapshot_protected=snapshot_protected,
            )
            return DeleteResult(
                key_bytes,
                True,
                tier,
                self.policy.window_us(tier),
                sequence,
                entry.offset,
            )

    def snapshot(self) -> Snapshot:
        with self._lock:
            self._snapshot_seq += 1
            snapshot = Snapshot(
                engine=self,
                snapshot_id=self._snapshot_seq,
                created_at_us=self.now_us(),
                view=self._index,
            )
            self._snapshots[snapshot.snapshot_id] = snapshot
            return snapshot

    def _snapshot_get(self, snapshot: Snapshot, key: bytes | str) -> bytes | None:
        key_bytes = Snapshot._key_bytes(key)
        location = snapshot.view.get(key_bytes)
        if location is None:
            return None
        segment = self._segments.get(location.segment_id)
        if segment is None:
            raise SnapshotExpiredError(
                f"snapshot {snapshot.snapshot_id} cannot read segment {location.segment_id}"
            )
        frame = segment.read_at(location.offset, location.size)
        if frame.kind == KIND_DELETE:
            return None
        return frame.value

    def _release_snapshot(self, snapshot_id: int) -> None:
        with self._lock:
            self._snapshots.pop(snapshot_id, None)

    def _snapshot_has_live_key_locked(self, key: bytes) -> bool:
        for snapshot in self._snapshots.values():
            location = snapshot.view.get(key)
            if location is not None and location.kind == KIND_PUT:
                return True
        return False

    def gc_cycle(self, now_us: int | None = None) -> GCStats:
        """Run one tiered reclamation pass.

        A tombstone is removed only after its tier window is inclusive and no
        active snapshot needs its pre-delete value.  Fully obsolete segments
        are unlinked; mixed segments are compacted by copying still-needed
        frames into a new segment before the old file is removed.
        """
        now = self.now_us() if now_us is None else int(now_us)
        stats = GCStats(cycles=1, candidate_tombstones=len(self._tombstones))
        with self._lock:
            purgeable: set[bytes] = set()
            for key, tombstone in self._tombstones.items():
                snapshot_protected = self._snapshot_has_live_key_locked(key)
                allowed = self.policy.purge_allowed(
                    deleted_at_us=tombstone.deleted_at_us,
                    now_us=now,
                    tier=tombstone.tier,
                    snapshot_pinned=snapshot_protected,
                )
                if allowed:
                    purgeable.add(key)
                elif snapshot_protected and self.policy.is_window_elapsed(
                    tombstone.deleted_at_us, now, tombstone.tier
                ):
                    stats.snapshot_blocked += 1

            reclaimed_keys: set[bytes] = set()
            for segment in list(self._segments.values()):
                if any(
                    segment.segment_id in snapshot.pinned_segments
                    for snapshot in self._snapshots.values()
                ):
                    stats.pinned_segments_skipped += 1
                    continue

                removable_entries: list[SegmentEntry] = []
                keep_entries: list[SegmentEntry] = []
                removable_bytes = 0
                for entry in segment.entries:
                    if self._entry_removable_locked(entry, segment, purgeable):
                        removable_entries.append(entry)
                        removable_bytes += entry.size
                    else:
                        keep_entries.append(entry)

                if not removable_entries:
                    continue

                if not keep_entries:
                    freed_bytes = segment.size
                    removed_id = segment.segment_id
                    segment.unlink()
                    self._segments.pop(removed_id, None)
                    if self._active_id == removed_id:
                        self._active_id = None
                    stats.removed_segments += 1
                    stats.freed_bytes += freed_bytes
                    stats.eligible_bytes += removable_bytes
                    continue

                new_segment = self.manager.create()
                new_id = new_segment.segment_id
                location_updates: list[tuple[RecordLocation, RecordLocation]] = []
                for entry in keep_entries:
                    raw = os_pread_all(segment.read_fd, entry.offset, entry.size)
                    new_entry = new_segment.append_raw(raw, entry)
                    old_location = self._location_for_entry_locked(segment.segment_id, entry)
                    if old_location is not None:
                        new_location = RecordLocation(
                            segment_id=new_id,
                            offset=new_entry.offset,
                            size=new_entry.size,
                            sequence=entry.sequence,
                            kind=entry.kind,
                            timestamp_us=entry.timestamp_us,
                            flags=entry.flags,
                        )
                        location_updates.append((old_location, new_location))

                for old_location, new_location in location_updates:
                    for key, location in list(self._index.items()):
                        if location == old_location:
                            self._index[key] = new_location
                            tombstone = self._tombstones.get(key)
                            if tombstone is not None and tombstone.location == old_location:
                                self._tombstones[key] = replace(
                                    tombstone,
                                    location=new_location,
                                )

                old_id = segment.segment_id
                was_active = self._active_id == old_id
                segment.unlink()
                self._segments.pop(old_id, None)
                self._segments[new_id] = new_segment
                if was_active:
                    self._active_id = new_id
                else:
                    new_segment.seal_writer()

                stats.compacted_segments += 1
                stats.freed_bytes += removable_bytes
                stats.eligible_bytes += removable_bytes

            reclaimed_keys = set()
            for key in purgeable:
                location = self._index.get(key)
                if (
                    location is not None
                    and location.kind == KIND_DELETE
                    and location.segment_id not in self._segments
                ):
                    reclaimed_keys.add(key)

            for key in reclaimed_keys:
                self._tombstones.pop(key, None)
                location = self._index.get(key)
                if location is not None and location.kind == KIND_DELETE:
                    self._index.pop(key, None)

            stats.purged_keys = len(reclaimed_keys)
            self.gc_stats.merge(stats)
            return stats

    def _entry_removable_locked(
        self,
        entry: SegmentEntry,
        segment: Segment,
        purgeable: set[bytes],
    ) -> bool:
        location = self._index.get(entry.key)
        is_current_here = (
            location is not None
            and location.segment_id == segment.segment_id
            and location.offset == entry.offset
        )
        if entry.kind == KIND_DELETE:
            return is_current_here and entry.key in purgeable

        if is_current_here and entry.kind == KIND_PUT:
            return False
        if entry.key in purgeable:
            return True
        if location is not None and location.kind == KIND_PUT:
            return (
                location.segment_id != segment.segment_id
                or location.offset != entry.offset
                or location.sequence > entry.sequence
            )
        return False

    def _location_for_entry_locked(
        self, segment_id: int, entry: SegmentEntry
    ) -> RecordLocation | None:
        for location in self._index.values():
            if (
                location.segment_id == segment_id
                and location.offset == entry.offset
                and location.size == entry.size
            ):
                return location
        return None

    def tombstone_count(self) -> int:
        with self._lock:
            return len(self._tombstones)

    def live_key_count(self) -> int:
        with self._lock:
            return sum(1 for location in self._index.values() if location.kind == KIND_PUT)


def os_pread_all(fd: int, offset: int, size: int) -> bytes:
    chunks: list[bytes] = []
    remaining = size
    current = offset
    while remaining > 0:
        chunk = os.pread(fd, remaining, current)
        if not chunk:
            raise OSError("short pread during segment compaction")
        chunks.append(chunk)
        current += len(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)
