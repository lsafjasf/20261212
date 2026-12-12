from __future__ import annotations

import random
import struct
from pathlib import Path

from .format import (
    CORRUPTION_KINDS,
    HEADER_STRUCT,
    KIND_DUPLICATE,
    KIND_MISSING_TERMINATOR,
    KIND_OUT_OF_RANGE,
    SEGMENT_SIZE,
    SEGMENT_STRUCT,
    TERM_MAGIC,
    Corruption,
)

WORD_POOL = (
    b"alpha ",
    b"beta ",
    b"gamma ",
    b"delta ",
    b"epsilon ",
    b"suffix ",
    b"rank ",
    b"terminator ",
    b"local ",
    b"reference ",
)


def compare_suffix(data: bytes, position: int, pattern: bytes) -> int:
    if position >= len(data) or position < 0:
        return 1
    available = len(data) - position
    common = min(available, len(pattern))
    for offset in range(common):
        source_byte = data[position + offset]
        pattern_byte = pattern[offset]
        if source_byte != pattern_byte:
            return -1 if source_byte < pattern_byte else 1
    if available < len(pattern):
        return -1
    if available > len(pattern):
        return 1
    return 0


def compare_prefix(data: bytes, position: int, pattern: bytes) -> int:
    """Compare only the query prefix for suffix-range binary search."""

    if position >= len(data) or position < 0:
        return 1
    available = len(data) - position
    common = min(available, len(pattern))
    for offset in range(common):
        source_byte = data[position + offset]
        pattern_byte = pattern[offset]
        if source_byte != pattern_byte:
            return -1 if source_byte < pattern_byte else 1
    if available < len(pattern):
        return -1
    return 0


def brute_suffix_array(data: bytes) -> list[int]:
    return sorted(range(len(data)), key=lambda position: data[position:])


def reference_interval(data: bytes, pattern: bytes) -> tuple[int, int, tuple[int, ...]]:
    suffix_array = brute_suffix_array(data)
    left = 0
    right = len(suffix_array)
    while left < right:
        middle = (left + right) // 2
        if compare_prefix(data, suffix_array[middle], pattern) < 0:
            left = middle + 1
        else:
            right = middle
    lower = left
    right = len(suffix_array)
    while left < right:
        middle = (left + right) // 2
        if compare_prefix(data, suffix_array[middle], pattern) <= 0:
            left = middle + 1
        else:
            right = middle
    upper = left
    return lower, upper, tuple(suffix_array[lower:upper])


def make_corpus(size: int, seed: int = 20261212) -> bytes:
    if size < 0:
        raise ValueError("size must be non-negative")
    rng = random.Random(seed)
    result = bytearray()
    while len(result) < size:
        choice = rng.randrange(3)
        if choice == 0:
            result.extend(rng.choice(WORD_POOL))
        elif choice == 1:
            token_length = rng.randint(1, 16)
            result.extend(bytes(rng.randrange(97, 123) for _ in range(token_length)))
            result.append(32)
        else:
            result.extend(b"abracadabra " * rng.randint(1, 8))
    return bytes(result[:size])


def random_pattern(data: bytes, rng: random.Random, max_length: int = 16) -> bytes:
    if not data:
        return b""
    position = rng.randrange(len(data))
    length = rng.randint(1, min(max_length, len(data) - position))
    return data[position:position + length]


def read_table_header(path: str | Path) -> dict[str, int | bytes]:
    with Path(path).open("rb") as handle:
        raw_header = handle.read(struct.calcsize(HEADER_STRUCT))
    values = struct.unpack(HEADER_STRUCT, raw_header)
    keys = (
        "magic", "version", "flags", "text_len", "rank_count", "width",
        "block_size", "block_count", "corpus_offset", "sa_offset",
        "rank_offset", "marker_offset", "segment_offset", "file_size",
        "header_crc",
    )
    return dict(zip(keys, values, strict=True))


def _pack_integer(width: int, value: int) -> bytes:
    return struct.pack("<I" if width == 4 else "<Q", value)


def _unpack_integer(width: int, raw: bytes) -> int:
    return struct.unpack("<I" if width == 4 else "<Q", raw)[0]


def _sa_entry_offset(header: dict[str, int | bytes], rank: int) -> int:
    return int(header["sa_offset"]) + rank * int(header["width"])


def inject_duplicate_suffix(
    path: str | Path,
    seed: int = 0,
    rank: int | None = None,
    source_rank: int | None = None,
) -> Corruption:
    header = read_table_header(path)
    count = int(header["rank_count"])
    width = int(header["width"])
    rng = random.Random(seed * 7919 + 17)
    target_rank = rng.randrange(count) if rank is None else rank
    if target_rank < 0 or target_rank >= count:
        raise ValueError("rank is outside the suffix array")
    if source_rank is None:
        source_rank = (target_rank + 1) % count
    if source_rank == target_rank and count > 1:
        source_rank = (target_rank + 1) % count

    path = Path(path)
    with path.open("r+b") as handle:
        target_offset = _sa_entry_offset(header, target_rank)
        source_offset = _sa_entry_offset(header, source_rank)
        handle.seek(target_offset)
        original_value = _unpack_integer(width, handle.read(width))
        handle.seek(source_offset)
        source_value = _unpack_integer(width, handle.read(width))
        handle.seek(target_offset)
        handle.write(_pack_integer(width, source_value))

    return Corruption(
        kind=KIND_DUPLICATE,
        rank=target_rank,
        offset=target_offset,
        expected=original_value,
        actual=source_value,
        message=f"SA rank {target_rank} copied rank {source_rank} position {source_value}",
    )


def inject_out_of_range_rank(
    path: str | Path,
    seed: int = 0,
    rank: int | None = None,
) -> Corruption:
    header = read_table_header(path)
    count = int(header["rank_count"])
    width = int(header["width"])
    rng = random.Random(seed * 104729 + 31)
    target_rank = rng.randrange(count) if rank is None else rank
    if target_rank < 0 or target_rank >= count:
        raise ValueError("rank is outside the suffix array")
    bad_value = (0xFFFFFFFF if width == 4 else 0xFFFFFFFFFFFFFFFF)
    offset = _sa_entry_offset(header, target_rank)
    with Path(path).open("r+b") as handle:
        handle.seek(offset)
        original_value = _unpack_integer(width, handle.read(width))
        handle.seek(offset)
        handle.write(_pack_integer(width, bad_value))
    return Corruption(
        kind=KIND_OUT_OF_RANGE,
        rank=target_rank,
        offset=offset,
        expected=original_value,
        actual=bad_value,
        message=f"SA rank {target_rank} references position {bad_value}",
    )


def inject_missing_terminator(
    path: str | Path,
    seed: int = 0,
    segment_index: int | None = None,
) -> Corruption:
    header = read_table_header(path)
    block_count = int(header["block_count"])
    rng = random.Random(seed * 15485863 + 7)
    selected = rng.randrange(block_count) if segment_index is None else segment_index
    if selected < 0 or selected >= block_count:
        raise ValueError("segment index is outside the table")
    segment_offset = int(header["segment_offset"]) + selected * SEGMENT_SIZE
    with Path(path).open("rb") as handle:
        handle.seek(segment_offset)
        start, end, term_offset, crc32 = struct.unpack(SEGMENT_STRUCT, handle.read(SEGMENT_SIZE))
        handle.seek(int(term_offset))
        marker = handle.read(4)
    if marker != TERM_MAGIC:
        raise RuntimeError(f"segment {selected} terminator marker is already absent")
    with Path(path).open("r+b") as handle:
        handle.seek(int(term_offset))
        handle.write(b"\x00\x00\x00\x00")
    return Corruption(
        kind=KIND_MISSING_TERMINATOR,
        rank=start,
        offset=int(term_offset),
        segment_start=start,
        segment_end=end,
        expected=TERM_MAGIC.decode("ascii"),
        actual="\\x00\\x00\\x00\\x00",
        message=f"segment [{start}, {end}) lost its TRM1 terminator marker",
    )


def inject_corruption(
    path: str | Path,
    kind: str,
    seed: int = 0,
    **kwargs: object,
) -> Corruption:
    if kind == KIND_DUPLICATE:
        return inject_duplicate_suffix(path, seed=seed, **kwargs)  # type: ignore[arg-type]
    if kind == KIND_OUT_OF_RANGE:
        return inject_out_of_range_rank(path, seed=seed, **kwargs)  # type: ignore[arg-type]
    if kind == KIND_MISSING_TERMINATOR:
        return inject_missing_terminator(path, seed=seed, **kwargs)  # type: ignore[arg-type]
    raise ValueError(f"unknown corruption kind: {kind}; expected one of {CORRUPTION_KINDS}")


def corruption_location_key(corruption: Corruption) -> tuple[str, int]:
    return corruption.kind, corruption.offset
