"""In-memory leveled priority queue.

Elements are grouped into *levels*.  Each level keeps its entries sorted by
(priority, sequence) in compact typed arrays plus a head cursor.  Pop always
returns the globally smallest (priority, sequence) head across levels, so the
priority queue ordering is preserved regardless of which level an element was
assigned to.

Using ``array.array`` instead of Python object lists keeps the index memory
small enough that even multi-hundred-thousand element queues stay well inside
the 256 MB total budget (payload bytes included).
"""

from __future__ import annotations

import bisect
from array import array
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class Entry:
    """One queue element."""

    priority: int
    sequence: int
    payload: bytes
    level_id: int


@dataclass(slots=True)
class _Level:
    level_id: int
    priorities: array = field(default_factory=lambda: array("q"))
    sequences: array = field(default_factory=lambda: array("Q"))
    payload_offsets: array = field(default_factory=lambda: array("Q"))
    payload_lengths: array = field(default_factory=lambda: array("I"))
    blob: bytearray = field(default_factory=bytearray)
    head: int = 0

    def size(self) -> int:
        return len(self.priorities)

    def alive_count(self) -> int:
        return len(self.priorities) - self.head

    def sort_keys(self) -> list[tuple[int, int]]:
        return list(zip(self.priorities, self.sequences))


class LeveledPriorityQueue:
    """Priority queue whose elements are partitioned into ordered levels."""

    def __init__(self) -> None:
        self._levels: dict[int, _Level] = {}
        self._total: int = 0
        self._next_sequence: int = 0

    # ------------------------------------------------------------------ basic
    @property
    def total_elements(self) -> int:
        return self._total

    def level_count(self) -> int:
        return len(self._levels)
    def level_ids(self) -> list[int]:
        return sorted(self._levels)

    def level_size(self, level_id: int) -> int:
        level = self._levels.get(level_id)
        return level.alive_count() if level is not None else 0

    def is_empty(self) -> bool:
        return self._total == 0

    def _ensure_level(self, level_id: int) -> _Level:
        level = self._levels.get(level_id)
        if level is None:
            level = _Level(level_id)
            self._levels[level_id] = level
        return level

    # ----------------------------------------------------------------- insert
    def push_level(self, level_id: int, priority: int, payload: bytes) -> int:
        """Insert an element into an explicit level, keeping it sorted."""
        sequence = self._next_sequence
        self._next_sequence += 1
        return self._insert(level_id, priority, sequence, bytes(payload))

    def push(self, priority: int, payload: bytes) -> int:
        """Push onto the default level 0."""
        return self.push_level(0, priority, payload)

    def bulk_load_level(
        self,
        level_id: int,
        entries: list[tuple[int, bytes]],
    ) -> None:
        """Load many ``(priority, payload)`` entries into one level in O(n log n).

        Entries are appended in one pass (payloads concatenated into the level
        blob) and the level is sorted once afterwards, avoiding the O(n^2)
        slot shifts that per-element sorted insertion would incur.
        """
        level = self._ensure_level(level_id)
        start_index = level.size()
        for priority, payload in entries:
            sequence = self._next_sequence
            self._next_sequence += 1
            offset = len(level.blob)
            level.blob.extend(payload)
            level.priorities.append(priority)
            level.sequences.append(sequence)
            level.payload_offsets.append(offset)
            level.payload_lengths.append(len(payload))
            self._total += 1
        self._sort_level(level, start_index)

    def bulk_rebuild_level(
        self,
        level_id: int,
        records: list[tuple[int, int, bytes]],
    ) -> None:
        """Rebuild a level from parsed ``(priority, sequence, payload)`` rows.

        Used by the deserializer: rows are sorted once and written straight
        into compact arrays in order, giving O(n log n) load instead of the
        O(n^2) cost of repeated sorted insertion.
        """
        ordered = sorted(records, key=lambda row: (row[0], row[1]))
        level = self._ensure_level(level_id)
        blob = bytearray()
        for priority, sequence, payload in ordered:
            offset = len(blob)
            blob.extend(payload)
            level.priorities.append(priority)
            level.sequences.append(sequence)
            level.payload_offsets.append(offset)
            level.payload_lengths.append(len(payload))
            self._total += 1
            self._next_sequence = max(self._next_sequence, sequence + 1)
        level.blob = blob

    def _sort_level(self, level: _Level, start_index: int) -> None:
        """Sort a freshly appended tail of one level by (priority, sequence)."""
        end = level.size()
        if end - start_index <= 1:
            return
        rows = list(
            zip(
                level.priorities[start_index:end],
                level.sequences[start_index:end],
                level.payload_offsets[start_index:end],
                level.payload_lengths[start_index:end],
            )
        )
        rows.sort(key=lambda row: (row[0], row[1]))
        for slot, (priority, sequence, offset, length) in enumerate(rows):
            idx = start_index + slot
            level.priorities[idx] = priority
            level.sequences[idx] = sequence
            level.payload_offsets[idx] = offset
            level.payload_lengths[idx] = length

    def _insert(
        self,
        level_id: int,
        priority: int,
        sequence: int,
        payload: bytes,
        payload_offset: int | None = None,
    ) -> int:
        """Shared insertion used by both push and the deserializer.

        The loader supplies an explicit ``payload_offset`` because the blob is
        rebuilt in file order; normal pushes append payload bytes to the level
        blob and use the resulting offset.
        """
        if sequence is None:
            sequence = self._next_sequence
        level = self._ensure_level(level_id)
        if payload_offset is None:
            payload_offset = len(level.blob)
            level.blob.extend(payload)
        keys = level.sort_keys()
        position = bisect.bisect_left(keys, (priority, sequence))
        # Prefix entries already consumed by pop must stay behind the cursor.
        position = max(position, level.head)
        level.priorities.insert(position, priority)
        level.sequences.insert(position, sequence)
        level.payload_offsets.insert(position, payload_offset)
        level.payload_lengths.insert(position, len(payload))
        self._total += 1
        return sequence

    # ------------------------------------------------------------------ remove
    def peek(self) -> Entry | None:
        best_level = self._best_level()
        if best_level is None:
            return None
        level = self._levels[best_level]
        idx = level.head
        return Entry(
            priority=level.priorities[idx],
            sequence=level.sequences[idx],
            payload=self._payload_at(level, idx),
            level_id=level.level_id,
        )

    def _best_level(self) -> int | None:
        best_level: int | None = None
        best_key: tuple[int, int] | None = None
        for level_id, level in self._levels.items():
            if level.alive_count() == 0:
                continue
            idx = level.head
            key = (level.priorities[idx], level.sequences[idx])
            if best_key is None or key < best_key:
                best_key = key
                best_level = level_id
        return best_level

    @staticmethod
    def _payload_at(level: _Level, idx: int) -> bytes:
        offset = level.payload_offsets[idx]
        length = level.payload_lengths[idx]
        return bytes(level.blob[offset : offset + length])

    def pop(self) -> Entry | None:
        """Remove and return the globally smallest element."""
        best_level = self._best_level()
        if best_level is None:
            return None
        level = self._levels[best_level]
        idx = level.head
        entry = Entry(
            priority=level.priorities[idx],
            sequence=level.sequences[idx],
            payload=self._payload_at(level, idx),
            level_id=level.level_id,
        )
        level.head += 1
        self._total -= 1
        return entry

    def drain(self) -> list[Entry]:
        out: list[Entry] = []
        while True:
            entry = self.pop()
            if entry is None:
                return out
            out.append(entry)

    # ------------------------------------------------------------------ memory
    def index_bytes(self) -> int:
        """Bytes used by the level index (no payload bytes)."""
        import sys

        total = sys.getsizeof(self._levels)
        for level in self._levels.values():
            total += sys.getsizeof(level)
            total += level.priorities.buffer_info()[1] * level.priorities.itemsize
            total += level.sequences.buffer_info()[1] * level.sequences.itemsize
            total += (
                level.payload_offsets.buffer_info()[1]
                * level.payload_offsets.itemsize
            )
            total += (
                level.payload_lengths.buffer_info()[1]
                * level.payload_lengths.itemsize
            )
        return total

    def payload_bytes(self) -> int:
        import sys

        # getsizeof(bytearray) already includes the allocated data bytes.
        return sum(sys.getsizeof(level.blob) for level in self._levels.values())

    def memory_bytes(self) -> int:
        """Total resident memory: index structures plus payload blobs."""
        return self.index_bytes() + self.payload_bytes()

    def internal_snapshot(self) -> tuple[dict[int, _Level], int]:
        """Expose level storage for the serializer."""
        return self._levels, self._next_sequence
