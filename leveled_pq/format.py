"""On-disk binary format for the leveled priority queue.

All multi-byte integers are big-endian.  The file is organized so that every
level segment is self describing and independently checksummed: a corrupted
level header or pointer can never make the loader read another level's data,
and a full boundary scan can recover every healthy segment without trusting
the level pointer chain at all.

Layout::

    [file header]
    [level 0 header][record 0][record 1] ... [record n-1]
    [level 1 header][records ...]
    ...
    [EOF marker]
    [payload blob: arbitrary bytes, referenced by offset/length]

Integrity guards
----------------
* File header carries a CRC32 over its own payload bytes.
* Each level header carries a CRC32 over its payload bytes (including the
  ``next_offset`` pointer, the element count and the declared record size).
* Every index record carries a CRC32 over (level id, priority, sequence,
  payload offset, payload length).  Records are fixed-size slots, so a record
  can only be re-synchronized on an exact slot boundary.
"""

from __future__ import annotations

import struct

FORMAT_VERSION = 1

# 0x4C505131 == "LPQ1"
MAGIC = b"LPQ1"
# 0x4C564C31 == "LVL1"
LEVEL_MAGIC = b"LVL1"
# 0x454F4631 == "EOF1"
EOF_MAGIC = b"EOF1"

# File header: magic(4) version(I) flags(I) level_count(I) payload_offset(Q)
# header_crc(I) = 24 bytes; the CRC covers everything except itself.
FILE_HEADER_FORMAT = ">4sIIIQI"
FILE_HEADER_SIZE = struct.calcsize(FILE_HEADER_FORMAT)
FILE_HEADER_CRC_PAYLOAD = struct.calcsize(">4sIIIQ")  # bytes before crc

# Level header: magic(4) level_id(I) flags(I) element_count(I) record_size(I)
# next_offset(Q) payload_base(Q) payload_size(Q) header_crc(I) = 44 bytes.
LEVEL_HEADER_FORMAT = ">4sIIIIQQQI"
LEVEL_HEADER_SIZE = struct.calcsize(LEVEL_HEADER_FORMAT)
LEVEL_HEADER_CRC_PAYLOAD = struct.calcsize(">4sIIIIQQQ")

# Index record: level_id(I) priority(q) sequence(Q) payload_offset(Q)
# payload_length(I) record_crc(I) = 32 bytes.
RECORD_FORMAT = ">IqQQII"
RECORD_SIZE = struct.calcsize(RECORD_FORMAT)
RECORD_CRC_PAYLOAD = struct.calcsize(">IqQQI")  # bytes before crc

# EOF marker: magic(4) total_levels(I) eof_crc(I) = 12 bytes.
EOF_FORMAT = ">4sII"
EOF_SIZE = struct.calcsize(EOF_FORMAT)
EOF_CRC_PAYLOAD = struct.calcsize(">4sI")

# Sentinel meaning "no next level" in the level pointer chain.
NO_NEXT_OFFSET = 0

# Limits used while validating untrusted headers/records.
MAX_LEVEL_COUNT = 1 << 20
MAX_RECORD_SIZE = 1 << 16


def crc32(data: bytes | bytearray | memoryview) -> int:
    import zlib

    return zlib.crc32(data) & 0xFFFFFFFF


def pack_file_header(level_count: int, payload_offset: int, flags: int = 0) -> bytes:
    payload = struct.pack(
        ">4sIIIQ", MAGIC, FORMAT_VERSION, flags, level_count, payload_offset
    )
    return payload + struct.pack(">I", crc32(payload))


def pack_level_header(
    level_id: int,
    element_count: int,
    next_offset: int,
    payload_base: int,
    payload_size: int,
    flags: int = 0,
) -> bytes:
    payload = struct.pack(
        ">4sIIIIQQQ",
        LEVEL_MAGIC,
        level_id,
        flags,
        element_count,
        RECORD_SIZE,
        next_offset,
        payload_base,
        payload_size,
    )
    return payload + struct.pack(">I", crc32(payload))


def pack_record(
    level_id: int,
    priority: int,
    sequence: int,
    payload_offset: int,
    payload_length: int,
) -> bytes:
    payload = struct.pack(
        ">IqQQI", level_id, priority, sequence, payload_offset, payload_length
    )
    return payload + struct.pack(">I", crc32(payload))


def pack_eof(total_levels: int) -> bytes:
    payload = struct.pack(">4sI", EOF_MAGIC, total_levels)
    return payload + struct.pack(">I", crc32(payload))


def unpack_file_header(buf: bytes | memoryview, offset: int = 0) -> dict | None:
    """Return parsed file header, or None when truncated or CRC fails."""
    if offset + FILE_HEADER_SIZE > len(buf):
        return None
    block = bytes(buf[offset : offset + FILE_HEADER_SIZE])
    magic, version, flags, level_count, payload_offset, stored_crc = struct.unpack(
        FILE_HEADER_FORMAT, block
    )
    if magic != MAGIC or stored_crc != crc32(block[:FILE_HEADER_CRC_PAYLOAD]):
        return None
    return {
        "version": version,
        "flags": flags,
        "level_count": level_count,
        "payload_offset": payload_offset,
    }


def unpack_level_header(buf: bytes | memoryview, offset: int) -> dict | None:
    """Return parsed level header, or None when truncated or CRC fails."""
    if offset + LEVEL_HEADER_SIZE > len(buf):
        return None
    block = bytes(buf[offset : offset + LEVEL_HEADER_SIZE])
    (
        magic,
        level_id,
        flags,
        element_count,
        record_size,
        next_offset,
        payload_base,
        payload_size,
        stored_crc,
    ) = struct.unpack(LEVEL_HEADER_FORMAT, block)
    if magic != LEVEL_MAGIC or stored_crc != crc32(block[:LEVEL_HEADER_CRC_PAYLOAD]):
        return None
    return {
        "offset": offset,
        "level_id": level_id,
        "flags": flags,
        "element_count": element_count,
        "record_size": record_size,
        "next_offset": next_offset,
        "payload_base": payload_base,
        "payload_size": payload_size,
        "records_end": offset + LEVEL_HEADER_SIZE + element_count * record_size,
    }


def unpack_record(buf: bytes | memoryview, offset: int) -> tuple | None:
    """Return (level_id, priority, sequence, payload_offset, payload_length)."""
    if offset + RECORD_SIZE > len(buf):
        return None
    block = bytes(buf[offset : offset + RECORD_SIZE])
    level_id, priority, sequence, payload_offset, payload_length, stored_crc = (
        struct.unpack(RECORD_FORMAT, block)
    )
    if stored_crc != crc32(block[:RECORD_CRC_PAYLOAD]):
        return None
    return level_id, priority, sequence, payload_offset, payload_length


def unpack_eof(buf: bytes | memoryview, offset: int) -> int | None:
    """Return the EOF level count, or None when truncated or CRC fails."""
    if offset + EOF_SIZE > len(buf):
        return None
    block = bytes(buf[offset : offset + EOF_SIZE])
    magic, total_levels, stored_crc = struct.unpack(EOF_FORMAT, block)
    if magic != EOF_MAGIC or stored_crc != crc32(block[:EOF_CRC_PAYLOAD]):
        return None
    return total_levels
