"""CRC-protected binary record frames.

On-disk layout::

    fixed header (28 bytes) | key | value | CRC32 (4 bytes)

The CRC covers the header, key and value.  The fixed header is intentionally
28 bytes, so the total per-frame overhead is 32 bytes.
"""

from __future__ import annotations

import os
import struct
import zlib
from dataclasses import dataclass

MAGIC = b"TT01"
VERSION = 1
HEADER_STRUCT = struct.Struct("<4sBBBBHIQIH")
CRC_STRUCT = struct.Struct("<I")
HEADER_SIZE = HEADER_STRUCT.size
CRC_SIZE = CRC_STRUCT.size
FRAME_OVERHEAD = HEADER_SIZE + CRC_SIZE

KIND_PUT = 1
KIND_DELETE = 2

FLAG_TIER_HOT = 0x01
FLAG_SNAPSHOT_PROTECTED = 0x02


class FrameError(Exception):
    """Base class for frame decoding failures."""


class TruncatedFrameError(FrameError):
    """A frame ends before its declared length."""


class FrameCRCError(FrameError):
    """A frame's CRC does not match its bytes."""


@dataclass(frozen=True, slots=True)
class Frame:
    kind: int
    flags: int
    key: bytes
    value: bytes
    timestamp_us: int
    sequence: int
    offset: int = 0
    size: int = 0

    @property
    def tier_hot(self) -> bool:
        return bool(self.flags & FLAG_TIER_HOT)

    @property
    def snapshot_protected(self) -> bool:
        return bool(self.flags & FLAG_SNAPSHOT_PROTECTED)


def encode_frame(
    *,
    kind: int,
    key: bytes | str,
    value: bytes | bytearray = b"",
    timestamp_us: int,
    sequence: int,
    flags: int = 0,
) -> bytes:
    key_bytes = _as_bytes(key, "key")
    value_bytes = bytes(value)
    if len(key_bytes) == 0:
        raise ValueError("key must not be empty")
    if len(key_bytes) > 0xFFFF:
        raise ValueError("key is too long for a frame")
    if len(value_bytes) > 0xFFFFFFFF:
        raise ValueError("value is too long for a frame")
    if sequence < 0 or sequence > 0xFFFFFFFF:
        raise ValueError("sequence must fit in uint32")
    if timestamp_us < 0 or timestamp_us > 0xFFFFFFFFFFFFFFFF:
        raise ValueError("timestamp must fit in uint64")

    header = HEADER_STRUCT.pack(
        MAGIC,
        VERSION,
        kind,
        flags,
        0,
        len(key_bytes),
        len(value_bytes),
        int(timestamp_us),
        int(sequence),
        0,
    )
    body = header + key_bytes + value_bytes
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return body + CRC_STRUCT.pack(crc)


def frame_total_size(key_len: int, value_len: int) -> int:
    return FRAME_OVERHEAD + int(key_len) + int(value_len)


def decode_frame_bytes(data: bytes | bytearray, offset: int = 0) -> Frame:
    data = bytes(data)
    if len(data) - offset < HEADER_SIZE:
        raise TruncatedFrameError("short frame header")
    magic, version, kind, flags, _reserved, key_len, value_len, timestamp_us, sequence, _reserved2 = (
        HEADER_STRUCT.unpack_from(data, offset)
    )
    if magic != MAGIC:
        raise FrameError(f"bad frame magic: {magic!r}")
    if version != VERSION:
        raise FrameError(f"unsupported frame version: {version}")
    total = frame_total_size(key_len, value_len)
    if len(data) - offset < total:
        raise TruncatedFrameError("short frame payload")

    frame_start = offset
    frame_end = offset + total
    stored_crc = CRC_STRUCT.unpack_from(data, frame_end - CRC_SIZE)[0]
    actual_crc = zlib.crc32(data[frame_start : frame_end - CRC_SIZE]) & 0xFFFFFFFF
    if stored_crc != actual_crc:
        raise FrameCRCError("frame CRC mismatch")

    key_start = frame_start + HEADER_SIZE
    key_end = key_start + key_len
    value_end = key_end + value_len
    return Frame(
        kind=kind,
        flags=flags,
        key=bytes(data[key_start:key_end]),
        value=bytes(data[key_end:value_end]),
        timestamp_us=timestamp_us,
        sequence=sequence,
        offset=frame_start,
        size=total,
    )


def read_frame(fd: int, offset: int, expected_size: int | None = None) -> Frame:
    header = os.pread(fd, HEADER_SIZE, offset)
    if len(header) == 0:
        raise EOFError("segment offset is at EOF")
    if len(header) < HEADER_SIZE:
        raise TruncatedFrameError("short frame header at segment tail")
    fields = HEADER_STRUCT.unpack(header)
    magic, version, kind, flags, _reserved, key_len, value_len, timestamp_us, sequence, _reserved2 = fields
    if magic != MAGIC:
        raise FrameError(f"bad frame magic at offset {offset}: {magic!r}")
    if version != VERSION:
        raise FrameError(f"unsupported frame version at offset {offset}: {version}")
    total = frame_total_size(key_len, value_len)
    if expected_size is not None and expected_size != total:
        raise FrameError(
            f"frame size mismatch at offset {offset}: expected {expected_size}, got {total}"
        )

    raw = os.pread(fd, total, offset)
    if len(raw) < total:
        raise TruncatedFrameError("short frame payload at segment tail")
    frame = decode_frame_bytes(raw, 0)
    return Frame(
        kind=frame.kind,
        flags=frame.flags,
        key=frame.key,
        value=frame.value,
        timestamp_us=frame.timestamp_us,
        sequence=frame.sequence,
        offset=offset,
        size=total,
    )


def iter_segment_frames(fd: int, file_size: int):
    """Yield valid frames in order, stopping at a clean or torn tail."""
    offset = 0
    while offset < file_size:
        try:
            header = os.pread(fd, HEADER_SIZE, offset)
        except OSError:
            raise
        if len(header) == 0:
            break
        if len(header) < HEADER_SIZE:
            break
        try:
            _magic, _version, _kind, _flags, _reserved, key_len, value_len, _ts, _seq, _r2 = (
                HEADER_STRUCT.unpack(header)
            )
            total = frame_total_size(key_len, value_len)
            if offset + total > file_size:
                break
            frame = read_frame(fd, offset, total)
        except (TruncatedFrameError, FrameCRCError, FrameError):
            # A torn append or corrupted tail must not hide already committed
            # frames.  Recovery stops at the first unreadable suffix.
            break
        yield frame
        offset += total


def _as_bytes(value: bytes | str | bytearray, name: str) -> bytes:
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    raise TypeError(f"{name} must be bytes or str, got {type(value).__name__}")
