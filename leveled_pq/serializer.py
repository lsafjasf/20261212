"""Serialization and corruption-tolerant loading for the leveled PQ.

Loading uses two independent discovery paths so that a bad level header or a
corrupted level pointer can never mask healthy elements:

1. **Pointer chain** - follow ``next_offset`` from the file header.  Fast and
   authoritative for intact files.
2. **Boundary scan** - scan for every ``LVL1`` signature and accept a header
   only when its own CRC validates.  Completely ignores the pointer chain.

The loader always runs the scan as well (unless a verified EOF marker proves
the chain covered the whole file), unions both discoveries, and then parses
each accepted level independently.  A level whose header CRC fails is skipped;
inside an accepted level, individual records whose CRC fails are dropped while
sibling records survive.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from . import format as fmt
from .format import (
    EOF_SIZE,
    FILE_HEADER_SIZE,
    LEVEL_HEADER_SIZE,
    LEVEL_MAGIC,
    NO_NEXT_OFFSET,
    RECORD_SIZE,
)
from .queue import LeveledPriorityQueue


@dataclass(slots=True)
class LoadOptions:
    """Knobs controlling how strict the loader is."""

    strict: bool = False
    # When strict, reject files whose header/EOF level counts disagree.
    require_counts_agree: bool = True
    # Reject a payload reference that points outside the payload blob region.
    bounds_check_payloads: bool = True


@dataclass(slots=True)
class LoadResult:
    """Outcome of a load, including recovered queue and corruption report."""

    queue: LeveledPriorityQueue
    recovered_levels: int
    recovered_elements: int
    declared_levels: int | None
    pointer_chain_ok: bool
    used_scan_fallback: bool
    bad_level_headers: list[int] = field(default_factory=list)
    bad_records: dict[int, int] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)

    @property
    def healthy(self) -> bool:
        return not self.errors and not self.bad_level_headers and not self.bad_records


# ======================================================================= write
def dumps(queue: LeveledPriorityQueue) -> bytes:
    """Serialize a queue to bytes in the leveled format."""
    levels, _next_seq = queue.internal_snapshot()
    level_ids = sorted(levels)

    # First pass: derive level offsets.  Everything before the payload blob
    # has fixed size, so offsets are known without buffering any records.
    level_sizes = [levels[level_id].size() for level_id in level_ids]
    blob_sizes = [len(levels[level_id].blob) for level_id in level_ids]
    level_offsets: list[int] = []
    cursor = FILE_HEADER_SIZE
    for count in level_sizes:
        level_offsets.append(cursor)
        cursor += LEVEL_HEADER_SIZE + count * RECORD_SIZE
    payload_offset = cursor + EOF_SIZE
    blob_bases: list[int] = []
    blob_cursor = payload_offset
    for blob_size in blob_sizes:
        blob_bases.append(blob_cursor)
        blob_cursor += blob_size

    # Second pass: emit the index region in one linear bytearray.
    index = bytearray()
    index += fmt.pack_file_header(len(level_ids), payload_offset)
    for pos, level_id in enumerate(level_ids):
        level = levels[level_id]
        next_offset = (
            level_offsets[pos + 1] if pos + 1 < len(level_ids) else NO_NEXT_OFFSET
        )
        index += fmt.pack_level_header(
            level_id,
            level.size(),
            next_offset,
            blob_bases[pos],
            blob_sizes[pos],
        )
        for idx in range(level.size()):
            index += fmt.pack_record(
                level_id,
                level.priorities[idx],
                level.sequences[idx],
                level.payload_offsets[idx],
                level.payload_lengths[idx],
            )
    index += fmt.pack_eof(len(level_ids))

    # Payload region: per-level blobs concatenated in level order.  Record
    # offsets are relative to their own level blob, which the loader rebuilds
    # independently, so no global offset remap is required.
    payload = bytearray()
    for level_id in level_ids:
        payload += levels[level_id].blob
    return bytes(index) + bytes(payload)


def dump(queue: LeveledPriorityQueue, file) -> None:
    """Serialize a queue to a writable binary file object."""
    file.write(dumps(queue))


# ======================================================================== read
def loads(data: bytes | bytearray | memoryview, options: LoadOptions | None = None) -> LoadResult:
    options = options or LoadOptions()
    buf = memoryview(bytes(data)) if not isinstance(data, memoryview) else data
    size = len(buf)
    errors: list[str] = []
    bad_level_headers: list[int] = []
    bad_records: dict[int, int] = {}

    header = fmt.unpack_file_header(buf, 0)
    declared_levels: int | None = None
    if header is None:
        errors.append("file header missing or CRC failed; relying on level scan")
    else:
        declared_levels = header["level_count"]
        if header["version"] != fmt.FORMAT_VERSION:
            errors.append(
                f"unexpected format version {header['version']}"
            )

    # --------------------------------------------------------- discovery path 1
    chain_headers: dict[int, dict] = {}
    pointer_chain_ok = header is not None
    if header is not None:
        cursor = FILE_HEADER_SIZE
        seen: set[int] = set()
        while cursor < size and cursor not in seen:
            seen.add(cursor)
            if fmt.unpack_eof(buf, cursor) is not None:
                break
            parsed = fmt.unpack_level_header(buf, cursor)
            if parsed is None:
                pointer_chain_ok = False
                errors.append(
                    f"level header at offset {cursor} failed CRC; chain broken"
                )
                break
            if not _header_bounds_valid(parsed, size):
                pointer_chain_ok = False
                errors.append(
                    f"level {parsed['level_id']} header out of bounds; chain broken"
                )
                break
            chain_headers[parsed["level_id"]] = parsed
            nxt = parsed["next_offset"]
            if nxt == NO_NEXT_OFFSET:
                break
            cursor = nxt

    # Check EOF marker; a valid EOF means the chain reached the true end.
    eof_total = _eof_after_chain(buf, chain_headers)
    eof_verified = eof_total is not None and eof_total == len(chain_headers)

    # --------------------------------------------------------- discovery path 2
    scanned_headers: dict[int, dict] = {}
    if not eof_verified:
        scanned_headers = _scan_level_headers(buf)

    merged: dict[int, dict] = dict(scanned_headers)
    merged.update(chain_headers)  # chain authoritative on overlap

    # Validate cross-level region consistency (no overlapping level segments).
    ordered = sorted(merged.values(), key=lambda h: h["offset"])
    for prev, cur in zip(ordered, ordered[1:]):
        if prev["records_end"] > cur["offset"]:
            errors.append(
                f"level {prev['level_id']} segment overlaps level "
                f"{cur['level_id']}; keeping both regions but flagging"
            )

    # ----------------------------------------------------------------- parse
    queue = LeveledPriorityQueue()
    payload_region_start = header["payload_offset"] if header else None
    recovered_elements = 0

    for parsed in ordered:
        level_id = parsed["level_id"]
        blob_base = parsed["payload_base"]
        payload_available = payload_region_start is not None and blob_base < len(buf)
        records, dropped = _parse_level_records(
            buf,
            parsed,
            blob_base if payload_available else None,
            size,
            options,
            errors,
        )
        if dropped:
            bad_records[level_id] = dropped
        if not records:
            # Header was healthy but every record was corrupted.
            if dropped:
                bad_level_headers.append(level_id)
            continue
        _rebuild_level(
            buf,
            queue,
            level_id,
            records,
            blob_base if payload_available else None,
        )
        recovered_elements += len(records)

    if declared_levels is not None and options.require_counts_agree:
        if declared_levels != queue.level_count():
            msg = (
                f"declared {declared_levels} levels but recovered "
                f"{queue.level_count()}"
            )
            if options.strict:
                raise CorruptFileError(msg)
            errors.append(msg)

    if options.strict and errors:
        raise CorruptFileError("; ".join(errors))

    return LoadResult(
        queue=queue,
        recovered_levels=queue.level_count(),
        recovered_elements=recovered_elements,
        declared_levels=declared_levels,
        pointer_chain_ok=pointer_chain_ok,
        used_scan_fallback=not eof_verified,
        bad_level_headers=bad_level_headers,
        bad_records=bad_records,
        errors=errors,
    )


def load(file, options: LoadOptions | None = None) -> LoadResult:
    """Load from a binary file object."""
    return loads(file.read(), options)


class CorruptFileError(Exception):
    """Raised in strict mode when a file fails validation."""


# ------------------------------------------------------------------ helpers
def _header_bounds_valid(parsed: dict, size: int) -> bool:
    if parsed["record_size"] != RECORD_SIZE:
        return False
    if parsed["element_count"] < 0 or parsed["element_count"] > fmt.MAX_LEVEL_COUNT:
        return False
    if parsed["records_end"] > size:
        return False
    nxt = parsed["next_offset"]
    if nxt != NO_NEXT_OFFSET and (nxt < FILE_HEADER_SIZE or nxt >= size):
        return False
    # Payload reachability is enforced per record in _parse_level_records so
    # that truncating the payload region does not invalidate an otherwise
    # healthy level header whose index records are still fully present.
    return True


def _eof_after_chain(buf: memoryview, chain_headers: dict[int, dict]) -> int | None:
    if not chain_headers:
        return fmt.unpack_eof(buf, FILE_HEADER_SIZE)
    last_end = max(h["records_end"] for h in chain_headers.values())
    return fmt.unpack_eof(buf, last_end)


def _scan_level_headers(buf: memoryview) -> dict[int, dict]:
    """Find every CRC-valid level header without using any pointers."""
    found: dict[int, dict] = {}
    size = len(buf)
    sig = LEVEL_MAGIC
    haystack = bytes(buf)
    pos = FILE_HEADER_SIZE
    while True:
        idx = haystack.find(sig, pos)
        if idx < 0:
            break
        candidate = idx
        parsed = fmt.unpack_level_header(buf, candidate)
        if parsed is not None and _header_bounds_valid(parsed, size):
            # CRC already validated the level id, so collisions are not
            # distinguishable from duplicate segments; keep the first.
            found.setdefault(parsed["level_id"], parsed)
            pos = candidate + LEVEL_HEADER_SIZE
        else:
            pos = candidate + 1
    return found


def _parse_level_records(
    buf: memoryview,
    parsed: dict,
    blob_base: int | None,
    size: int,
    options: LoadOptions,
    errors: list[str],
) -> tuple[list[tuple], int]:
    level_id = parsed["level_id"]
    count = parsed["element_count"]
    start = parsed["offset"] + LEVEL_HEADER_SIZE
    records: list[tuple] = []
    dropped = 0
    for slot in range(count):
        offset = start + slot * RECORD_SIZE
        record = fmt.unpack_record(buf, offset)
        if record is None:
            dropped += 1
            continue
        rec_level, priority, sequence, p_offset, p_length = record
        # The level id inside every record must match the enclosing header.
        if rec_level != level_id:
            errors.append(
                f"record level id {rec_level} != header {level_id} at "
                f"offset {offset}; rejecting record"
            )
            dropped += 1
            continue
        payload_ok = True
        if blob_base is not None:
            global_end = blob_base + p_offset + p_length
            if p_offset < 0 or global_end > size:
                # Payload bytes were truncated/corrupted away.  Keep the index
                # record (element identity is intact) but mark the payload as
                # unreachable so it is rebuilt as empty bytes.
                payload_ok = False
                errors.append(
                    f"level {level_id} record at {offset} payload outside "
                    f"surviving bytes; index retained, payload emptied"
                )
        elif options.bounds_check_payloads and parsed["payload_size"] > 0:
            payload_ok = False
        if not payload_ok and options.strict:
            raise CorruptFileError(
                f"level {level_id} record at {offset} payload unreachable"
            )
        records.append((priority, sequence, p_offset, p_length, payload_ok))
    return records, dropped


def _rebuild_level(
    buf: memoryview,
    queue: LeveledPriorityQueue,
    level_id: int,
    records: list[tuple],
    blob_base: int | None,
) -> None:
    """Rebuild one level, remapping global file offsets to local payload bytes."""
    rows: list[tuple[int, int, bytes]] = []
    for priority, sequence, file_local_offset, p_length, payload_ok in records:
        if blob_base is None or not payload_ok:
            payload = b""
        else:
            start = blob_base + file_local_offset
            payload = bytes(buf[start : start + p_length])
        rows.append((priority, sequence, payload))
    queue.bulk_rebuild_level(level_id, rows)
