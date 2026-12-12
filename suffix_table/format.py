from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

MAGIC = b"SLT1"
TERM_MAGIC = b"TRM1"
VERSION = 1
HEADER_SIZE = 96
DEFAULT_BLOCK_SIZE = 2048

KIND_DUPLICATE = "duplicate_suffix"
KIND_OUT_OF_RANGE = "out_of_bounds_rank"
KIND_MISSING_TERMINATOR = "missing_terminator"
CORRUPTION_KINDS = (
    KIND_DUPLICATE,
    KIND_OUT_OF_RANGE,
    KIND_MISSING_TERMINATOR,
)

HEADER_STRUCT = "<4sHHQQBIIQQQQQQI"
HEADER_CRC_LENGTH = 81
SEGMENT_STRUCT = "<QQQI"
SEGMENT_SIZE = 28
MARKER_SIZE = 8


@dataclass(frozen=True, slots=True)
class SegmentInfo:
    start: int
    end: int
    term_offset: int
    crc32: int
    marker_present: bool = True


@dataclass(frozen=True, slots=True)
class Corruption:
    kind: str
    offset: int
    rank: int | None = None
    segment_start: int | None = None
    segment_end: int | None = None
    expected: Any = None
    actual: Any = None
    message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "rank": self.rank,
            "offset": self.offset,
            "segment_start": self.segment_start,
            "segment_end": self.segment_end,
            "expected": self.expected,
            "actual": self.actual,
            "message": self.message,
        }


@dataclass(slots=True)
class ValidationResult:
    lo: int
    hi: int
    corruptions: list[Corruption] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.corruptions

    def to_dict(self) -> dict[str, Any]:
        return {
            "interval": [self.lo, self.hi],
            "ok": self.ok,
            "corruptions": [item.to_dict() for item in self.corruptions],
        }


@dataclass(frozen=True, slots=True)
class QueryResult:
    pattern: bytes
    lo: int
    hi: int
    starts: tuple[int, ...]
    corruptions: tuple[Corruption, ...] = ()
    validated: bool = False

    @property
    def safe(self) -> bool:
        return not self.corruptions

    def to_dict(self) -> dict[str, Any]:
        return {
            "pattern_hex": self.pattern.hex(),
            "pattern_text": self.pattern.decode("utf-8", errors="replace"),
            "lo": self.lo,
            "hi": self.hi,
            "count": len(self.starts),
            "starts": list(self.starts),
            "validated": self.validated,
            "safe": self.safe,
            "corruptions": [item.to_dict() for item in self.corruptions],
        }


def align8(value: int) -> int:
    return (value + 7) & ~7


def array_width(count: int) -> int:
    return 8 if count > 0xFFFFFFFF else 4
