"""Append-only durable commit log with framed, checksummed records.

On-disk frame layout (all integers little-endian):

    magic (4) | lsn (8) | length (4) | crc32 (4) | payload (length)

Appends are contiguous: the next record must have LSN ``last_lsn + 1``.
Re-applying an already stored LSN is idempotent when the payload matches,
which is what lets retried deliveries never produce duplicate commits.
"""

from __future__ import annotations

import os
import struct
import zlib
from collections.abc import Iterator

from .errors import CorruptRecordError, DuplicatePayloadError, GapError
from .hwm import INITIAL_LSN

MAGIC = b"RPLG"
HEADER = struct.Struct("<4sQI I")
LOG_FILENAME = "commit.log"


class CommitLog:
    def __init__(self, path: str, *, fsync: bool = True):
        self.path = path
        self._fsync_enabled = fsync
        os.makedirs(path, exist_ok=True)
        self._file_path = os.path.join(path, LOG_FILENAME)
        self._file = open(self._file_path, "ab+", buffering=0)
        try:
            self._file.seek(0)
            self._last_lsn = (
                INITIAL_LSN if os.path.getsize(self._file_path) == 0 else None
            )
            if self._last_lsn is None:
                self._last_lsn = self._recover()
        except BaseException:
            self._file.close()
            raise

    @property
    def last_lsn(self) -> int:
        return self._last_lsn

    def _recover(self) -> int:
        last = INITIAL_LSN
        for lsn, _payload in self._read_all():
            last = lsn
        self._file.seek(0, os.SEEK_END)
        return last

    def append(self, lsn: int, payload: bytes, *, fsync: bool | None = None) -> bool:
        """Append one record. Returns False when it was already committed."""
        if not isinstance(payload, bytes):
            raise TypeError("payload must be bytes")
        if lsn <= self._last_lsn:
            existing = self._read_payload(lsn)
            if existing == payload:
                return False
            raise DuplicatePayloadError(
                f"lsn {lsn} already committed with a different payload"
            )
        expected = self._last_lsn + 1
        if lsn != expected:
            raise GapError(f"expected lsn {expected}, got {lsn}")
        frame = HEADER.pack(MAGIC, lsn, len(payload), zlib.crc32(payload)) + payload
        self._file.write(frame)
        should_fsync = self._fsync_enabled if fsync is None else fsync
        if should_fsync:
            self._file.flush()
            os.fsync(self._file.fileno())
        self._last_lsn = lsn
        return True

    def read(self, lsn: int) -> bytes | None:
        return self._read_payload(lsn)

    def _read_payload(self, wanted: int) -> bytes | None:
        for lsn, payload in self._read_all():
            if lsn == wanted:
                return payload
            if lsn > wanted:
                break
        return None

    def iter_records(self, start_lsn: int = 0) -> Iterator[tuple[int, bytes]]:
        for lsn, payload in self._read_all():
            if lsn >= start_lsn:
                yield lsn, payload

    def _read_all(self) -> Iterator[tuple[int, bytes]]:
        self._file.seek(0)
        while True:
            header = self._file.read(HEADER.size)
            if not header:
                break
            if len(header) < HEADER.size:
                raise CorruptRecordError("truncated frame header")
            magic, lsn, length, checksum = HEADER.unpack(header)
            if magic != MAGIC:
                raise CorruptRecordError(f"bad magic at lsn slot {lsn}")
            payload = self._file.read(length)
            if len(payload) != length:
                raise CorruptRecordError(f"truncated payload for lsn {lsn}")
            if zlib.crc32(payload) != checksum:
                raise CorruptRecordError(f"checksum mismatch for lsn {lsn}")
            yield lsn, payload

    def close(self) -> None:
        if not self._file.closed:
            self._file.close()

    def __enter__(self) -> "CommitLog":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
