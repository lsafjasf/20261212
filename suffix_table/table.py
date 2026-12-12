from __future__ import annotations

import struct
import sys
import zlib
from array import array
from bisect import bisect_right
from pathlib import Path
from typing import Iterable, Sequence

from .format import (
    CORRUPTION_KINDS,
    DEFAULT_BLOCK_SIZE,
    HEADER_CRC_LENGTH,
    HEADER_SIZE,
    HEADER_STRUCT,
    MARKER_SIZE,
    MAGIC,
    SEGMENT_SIZE,
    SEGMENT_STRUCT,
    TERM_MAGIC,
    VERSION,
    Corruption,
    KIND_DUPLICATE,
    KIND_MISSING_TERMINATOR,
    KIND_OUT_OF_RANGE,
    QueryResult,
    SegmentInfo,
    ValidationResult,
    align8,
    array_width,
)
from .reference import compare_prefix
from .sais import build_rank, build_sa


class SuffixTableError(ValueError):
    pass


class SuffixLookupTable:
    """Compact suffix array with rank cross-checks and local validation."""

    def __init__(
        self,
        text: bytes,
        suffix_array: array,
        rank_array: array,
        segments: Sequence[SegmentInfo],
        block_size: int = DEFAULT_BLOCK_SIZE,
        width: int | None = None,
        term_markers: bytearray | None = None,
        source_path: str | Path | None = None,
        sa_offset: int = 0,
        rank_offset: int = 0,
        segment_offset: int = 0,
        marker_offset: int = 0,
    ) -> None:
        self.text = bytes(text)
        self.sa = suffix_array
        self.rank = rank_array
        self.segments = tuple(segments)
        self.block_size = block_size
        self.width = width or array_width(len(self.text))
        self.term_markers = (
            term_markers
            if term_markers is not None
            else bytearray(b"\x01") * len(self.segments)
        )
        self.source_path = Path(source_path) if source_path else None
        self.sa_offset = sa_offset
        self.rank_offset = rank_offset
        self.segment_offset = segment_offset
        self.marker_offset = marker_offset
        self._segment_starts = tuple(segment.start for segment in self.segments)

    @classmethod
    def build(cls, text: bytes | bytearray | memoryview, block_size: int = DEFAULT_BLOCK_SIZE) -> "SuffixLookupTable":
        corpus = bytes(text)
        if not corpus:
            raise SuffixTableError("suffix table requires a non-empty corpus")
        if block_size <= 0:
            raise SuffixTableError("block_size must be positive")
        suffix_array = build_sa(corpus)
        count = len(corpus)
        rank_array = build_rank(suffix_array, count)
        block_count = (count + block_size - 1) // block_size
        segments = tuple(
            SegmentInfo(
                start=block_index * block_size,
                end=min(count, (block_index + 1) * block_size),
                term_offset=0,
                crc32=0,
                marker_present=True,
            )
            for block_index in range(block_count)
        )
        return cls(corpus, suffix_array, rank_array, segments, block_size)

    @property
    def count(self) -> int:
        return len(self.text)

    @property
    def block_count(self) -> int:
        return len(self.segments)

    def baseline_index_bytes(self) -> int:
        return len(self.sa) * self.sa.itemsize + len(self.rank) * self.rank.itemsize

    def validation_metadata_bytes(self) -> int:
        return HEADER_SIZE + MARKER_SIZE * self.block_count + SEGMENT_SIZE * self.block_count

    def estimated_index_bytes(self) -> int:
        return self.baseline_index_bytes() + self.validation_metadata_bytes()

    @staticmethod
    def _array_little_endian_bytes(values: array) -> bytes:
        raw = values.tobytes()
        if sys.byteorder != "little":
            values.byteswap()
            raw = values.tobytes()
            values.byteswap()
        return raw

    def _offsets(self) -> dict[str, int]:
        corpus_offset = HEADER_SIZE
        sa_offset = align8(corpus_offset + len(self.text))
        rank_offset = sa_offset + self.count * self.width
        marker_region_offset = rank_offset + self.count * self.width
        segment_offset = marker_region_offset + MARKER_SIZE * self.block_count
        file_size = segment_offset + SEGMENT_SIZE * self.block_count
        return {
            "corpus_offset": corpus_offset,
            "sa_offset": sa_offset,
            "rank_offset": rank_offset,
            "marker_offset": marker_region_offset,
            "segment_offset": segment_offset,
            "file_size": file_size,
        }

    def _block_crc(self, block_index: int) -> int:
        segment = self.segments[block_index]
        block_values = self.sa[segment.start:segment.end]
        return zlib.crc32(self._array_little_endian_bytes(block_values)) & 0xFFFFFFFF

    def save(self, path: str | Path) -> Path:
        destination = Path(path)
        destination.parent.mkdir(parents=True, exist_ok=True)
        offsets = self._offsets()
        updated_segments: list[SegmentInfo] = []
        marker_records: list[tuple[int, int]] = []

        with destination.open("wb") as handle:
            handle.write(b"\x00" * HEADER_SIZE)
            handle.write(self.text)
            padding = offsets["sa_offset"] - (offsets["corpus_offset"] + len(self.text))
            if padding:
                handle.write(b"\x00" * padding)
            handle.write(self._array_little_endian_bytes(self.sa))
            handle.write(self._array_little_endian_bytes(self.rank))

            for block_index, segment in enumerate(self.segments):
                crc = self._block_crc(block_index)
                term_offset = offsets["marker_offset"] + block_index * MARKER_SIZE
                marker_records.append((term_offset, crc))
                handle.write(TERM_MAGIC)
                handle.write(struct.pack("<I", crc))
                updated_segments.append(
                    SegmentInfo(segment.start, segment.end, term_offset, crc, True)
                )

            for segment, (term_offset, crc) in zip(updated_segments, marker_records, strict=True):
                handle.write(
                    struct.pack(
                        SEGMENT_STRUCT,
                        segment.start,
                        segment.end,
                        term_offset,
                        crc,
                    )
                )

            header_without_crc = struct.pack(
                HEADER_STRUCT,
                MAGIC,
                VERSION,
                0,
                len(self.text),
                self.count,
                self.width,
                self.block_size,
                self.block_count,
                offsets["corpus_offset"],
                offsets["sa_offset"],
                offsets["rank_offset"],
                offsets["marker_offset"],
                offsets["segment_offset"],
                offsets["file_size"],
                0,
            )
            header_crc = zlib.crc32(header_without_crc[:HEADER_CRC_LENGTH]) & 0xFFFFFFFF
            header = struct.pack(
                HEADER_STRUCT,
                MAGIC,
                VERSION,
                0,
                len(self.text),
                self.count,
                self.width,
                self.block_size,
                self.block_count,
                offsets["corpus_offset"],
                offsets["sa_offset"],
                offsets["rank_offset"],
                offsets["marker_offset"],
                offsets["segment_offset"],
                offsets["file_size"],
                header_crc,
            )
            handle.seek(0)
            handle.write(header)

        self.segments = tuple(updated_segments)
        self.term_markers = bytearray(b"\x01") * self.block_count
        self.source_path = destination
        self.sa_offset = offsets["sa_offset"]
        self.rank_offset = offsets["rank_offset"]
        self.marker_offset = offsets["marker_offset"]
        self.segment_offset = offsets["segment_offset"]
        return destination

    @staticmethod
    def _read_array(handle, offset: int, count: int, width: int) -> array:
        handle.seek(offset)
        raw = handle.read(count * width)
        if len(raw) != count * width:
            raise SuffixTableError("truncated suffix/rank array")
        values = array("I" if width == 4 else "Q")
        values.frombytes(raw)
        if sys.byteorder != "little":
            values.byteswap()
        return values

    @classmethod
    def load(cls, path: str | Path) -> "SuffixLookupTable":
        destination = Path(path)
        with destination.open("rb") as handle:
            header_raw = handle.read(HEADER_SIZE)
            header_size = struct.calcsize(HEADER_STRUCT)
            if len(header_raw) < header_size:
                raise SuffixTableError("suffix table header is truncated")
            values = struct.unpack(HEADER_STRUCT, header_raw[:header_size])
            keys = (
                "magic", "version", "flags", "text_len", "rank_count", "width",
                "block_size", "block_count", "corpus_offset", "sa_offset",
                "rank_offset", "marker_offset", "segment_offset", "file_size",
                "header_crc",
            )
            header = dict(zip(keys, values, strict=True))
            if header["magic"] != MAGIC:
                raise SuffixTableError("bad suffix table magic")
            if header["version"] != VERSION:
                raise SuffixTableError(f"unsupported suffix table version: {header['version']}")
            actual_crc = zlib.crc32(header_raw[:HEADER_CRC_LENGTH]) & 0xFFFFFFFF
            if actual_crc != int(header["header_crc"]):
                raise SuffixTableError("suffix table header CRC mismatch")

            count = int(header["rank_count"])
            text_length = int(header["text_len"])
            width = int(header["width"])
            block_count = int(header["block_count"])
            if width not in (4, 8) or count == 0:
                raise SuffixTableError("invalid suffix array width or count")

            handle.seek(int(header["corpus_offset"]))
            text = handle.read(text_length)
            if len(text) != text_length:
                raise SuffixTableError("truncated corpus")

            suffix_array = cls._read_array(
                handle, int(header["sa_offset"]), count, width
            )
            rank_array = cls._read_array(
                handle, int(header["rank_offset"]), count, width
            )

            segments: list[SegmentInfo] = []
            term_markers = bytearray(block_count)
            handle.seek(int(header["segment_offset"]))
            for block_index in range(block_count):
                record = handle.read(SEGMENT_SIZE)
                if len(record) != SEGMENT_SIZE:
                    raise SuffixTableError("truncated segment table")
                start, end, term_offset, crc32 = struct.unpack(SEGMENT_STRUCT, record)
                handle.seek(int(term_offset))
                marker = handle.read(4)
                marker_present = marker == TERM_MAGIC
                term_markers[block_index] = 1 if marker_present else 0
                segments.append(
                    SegmentInfo(
                        start=int(start),
                        end=int(end),
                        term_offset=int(term_offset),
                        crc32=int(crc32),
                        marker_present=marker_present,
                    )
                )
                handle.seek(int(header["segment_offset"]) + (block_index + 1) * SEGMENT_SIZE)

        return cls(
            text=text,
            suffix_array=suffix_array,
            rank_array=rank_array,
            segments=segments,
            block_size=int(header["block_size"]),
            width=width,
            term_markers=term_markers,
            source_path=destination,
            sa_offset=int(header["sa_offset"]),
            rank_offset=int(header["rank_offset"]),
            segment_offset=int(header["segment_offset"]),
            marker_offset=int(header["marker_offset"]),
        )

    @staticmethod
    def normalize_pattern(pattern: str | bytes | bytearray) -> bytes:
        if isinstance(pattern, str):
            return pattern.encode("utf-8")
        return bytes(pattern)

    def compare_rank(self, rank: int, pattern: bytes) -> int:
        return compare_prefix(self.text, int(self.sa[rank]), pattern)

    def rank_interval(self, pattern: str | bytes | bytearray) -> tuple[int, int]:
        needle = self.normalize_pattern(pattern)
        count = self.count
        lower = 0
        upper = count
        while lower < upper:
            middle = (lower + upper) // 2
            if self.compare_rank(middle, needle) < 0:
                lower = middle + 1
            else:
                upper = middle
        left = lower
        upper = count
        while lower < upper:
            middle = (lower + upper) // 2
            if self.compare_rank(middle, needle) <= 0:
                lower = middle + 1
            else:
                upper = middle
        return left, lower

    def _overlapping_segments(self, lo: int, hi: int) -> Iterable[tuple[int, SegmentInfo]]:
        first = bisect_right(self._segment_starts, lo) - 1
        if first < 0:
            first = 0
        for index in range(first, self.block_count):
            segment = self.segments[index]
            if segment.start >= hi:
                break
            if segment.end > lo:
                yield index, segment

    def validate_interval(
        self,
        lo: int,
        hi: int,
        kinds: Iterable[str] | None = None,
    ) -> ValidationResult:
        if not 0 <= lo <= hi <= self.count:
            raise SuffixTableError("validation interval must satisfy 0 <= lo <= hi <= count")
        enabled = set(CORRUPTION_KINDS if kinds is None else kinds)
        report = ValidationResult(lo=lo, hi=hi)

        if KIND_OUT_OF_RANGE in enabled or KIND_DUPLICATE in enabled:
            for rank in range(lo, hi):
                position = int(self.sa[rank])
                offset = self.sa_offset + rank * self.width
                if KIND_OUT_OF_RANGE in enabled and not 0 <= position < self.count:
                    report.corruptions.append(
                        Corruption(
                            kind=KIND_OUT_OF_RANGE,
                            rank=rank,
                            offset=offset,
                            segment_start=self._segment_start_at(rank),
                            segment_end=self._segment_end_at(rank),
                            expected=f"0 <= position < {self.count}",
                            actual=position,
                            message=f"SA rank {rank} is out of bounds",
                        )
                    )
                elif KIND_DUPLICATE in enabled and 0 <= position < self.count:
                    inverse_rank = int(self.rank[position])
                    if inverse_rank != rank:
                        report.corruptions.append(
                            Corruption(
                                kind=KIND_DUPLICATE,
                                rank=rank,
                                offset=offset,
                                segment_start=self._segment_start_at(rank),
                                segment_end=self._segment_end_at(rank),
                                expected=rank,
                                actual=inverse_rank,
                                message=(
                                    f"SA rank {rank} points to position {position}; "
                                    f"rank[{position}]={inverse_rank}"
                                ),
                            )
                        )

        if KIND_MISSING_TERMINATOR in enabled:
            for segment_index, segment in self._overlapping_segments(lo, hi):
                if not self.term_markers[segment_index]:
                    report.corruptions.append(
                        Corruption(
                            kind=KIND_MISSING_TERMINATOR,
                            rank=segment.start,
                            offset=segment.term_offset,
                            segment_start=segment.start,
                            segment_end=segment.end,
                            expected=TERM_MAGIC.decode("ascii"),
                            actual="missing",
                            message=(
                                f"terminator marker for segment "
                                f"[{segment.start}, {segment.end}) is absent"
                            ),
                        )
                    )
        return report

    def _segment_start_at(self, rank: int) -> int | None:
        index = min(rank // self.block_size, self.block_count - 1)
        return self.segments[index].start if self.segments else None

    def _segment_end_at(self, rank: int) -> int | None:
        index = min(rank // self.block_size, self.block_count - 1)
        return self.segments[index].end if self.segments else None

    def lookup_interval(
        self,
        pattern: str | bytes | bytearray,
        validate: bool = True,
        kinds: Iterable[str] | None = None,
    ) -> QueryResult:
        needle = self.normalize_pattern(pattern)
        lo, hi = self.rank_interval(needle)
        if not validate:
            return QueryResult(
                pattern=needle,
                lo=lo,
                hi=hi,
                starts=tuple(int(position) for position in self.sa[lo:hi]),
                validated=False,
            )
        report = self.validate_interval(lo, hi, kinds)
        if report.corruptions:
            return QueryResult(
                pattern=needle,
                lo=lo,
                hi=hi,
                starts=(),
                corruptions=tuple(report.corruptions),
                validated=True,
            )
        return QueryResult(
            pattern=needle,
            lo=lo,
            hi=hi,
            starts=tuple(int(position) for position in self.sa[lo:hi]),
            validated=True,
        )

    def query_rank_interval(
        self,
        lo: int,
        hi: int,
        kinds: Iterable[str] | None = None,
    ) -> QueryResult:
        report = self.validate_interval(lo, hi, kinds)
        if report.corruptions:
            return QueryResult(
                pattern=b"",
                lo=lo,
                hi=hi,
                starts=(),
                corruptions=tuple(report.corruptions),
                validated=True,
            )
        return QueryResult(
            pattern=b"",
            lo=lo,
            hi=hi,
            starts=tuple(int(position) for position in self.sa[lo:hi]),
            validated=True,
        )

    def query(self, pattern: str | bytes | bytearray) -> QueryResult:
        return self.lookup_interval(pattern, validate=True)
