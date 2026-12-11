"""Append-only segment file management."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from .frames import Frame, read_frame

SEGMENT_PREFIX = "seg-"
SEGMENT_SUFFIX = ".log"
SEGMENT_NAME_RE = re.compile(r"^seg-(\d{8})\.log$")


@dataclass(slots=True)
class SegmentEntry:
    offset: int
    size: int
    sequence: int
    kind: int
    flags: int
    key: bytes
    timestamp_us: int


@dataclass(slots=True)
class Segment:
    segment_id: int
    path: Path
    read_fd: int
    write_fd: int | None = None
    size: int = 0
    entries: list[SegmentEntry] = field(default_factory=list)

    @classmethod
    def open_for_read(cls, segment_id: int, path: Path) -> "Segment":
        read_fd = os.open(path, os.O_RDONLY | os.O_CREAT, 0o600)
        try:
            size = path.stat().st_size
        except OSError:
            os.close(read_fd)
            raise
        return cls(
            segment_id=segment_id,
            path=path,
            read_fd=read_fd,
            size=size,
        )

    def open_writer(self) -> None:
        if self.write_fd is None:
            self.write_fd = os.open(
                self.path,
                os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                0o600,
            )

    def append_frame(self, frame_bytes: bytes, frame: Frame) -> SegmentEntry:
        if self.write_fd is None:
            self.open_writer()
        assert self.write_fd is not None
        offset = self.size
        _write_all(self.write_fd, frame_bytes)
        self.size += len(frame_bytes)
        entry = SegmentEntry(
            offset=offset,
            size=len(frame_bytes),
            sequence=frame.sequence,
            kind=frame.kind,
            flags=frame.flags,
            key=frame.key,
            timestamp_us=frame.timestamp_us,
        )
        self.entries.append(entry)
        return entry

    def append_raw(self, raw: bytes, source: SegmentEntry) -> SegmentEntry:
        if self.write_fd is None:
            self.open_writer()
        assert self.write_fd is not None
        offset = self.size
        _write_all(self.write_fd, raw)
        self.size += len(raw)
        entry = SegmentEntry(
            offset=offset,
            size=len(raw),
            sequence=source.sequence,
            kind=source.kind,
            flags=source.flags,
            key=source.key,
            timestamp_us=source.timestamp_us,
        )
        self.entries.append(entry)
        return entry

    def read_entry(self, entry: SegmentEntry) -> Frame:
        return read_frame(self.read_fd, entry.offset, entry.size)

    def read_at(self, offset: int, size: int) -> Frame:
        return read_frame(self.read_fd, offset, size)

    def sync(self) -> None:
        if self.write_fd is not None:
            os.fsync(self.write_fd)

    def seal_writer(self) -> None:
        if self.write_fd is not None:
            os.close(self.write_fd)
            self.write_fd = None

    def close(self) -> None:
        self.seal_writer()
        try:
            os.close(self.read_fd)
        except OSError:
            pass

    def unlink(self) -> None:
        self.close()
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass


class SegmentManager:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.directory = self.root / "segments"
        self.directory.mkdir(parents=True, exist_ok=True)

    def segment_path(self, segment_id: int) -> Path:
        return self.directory / f"{SEGMENT_PREFIX}{segment_id:08d}{SEGMENT_SUFFIX}"

    def list_ids(self) -> list[int]:
        ids: list[int] = []
        for path in self.directory.iterdir():
            match = SEGMENT_NAME_RE.match(path.name)
            if match and path.is_file():
                ids.append(int(match.group(1)))
        return sorted(ids)

    def next_id(self) -> int:
        ids = self.list_ids()
        return (max(ids) + 1) if ids else 1

    def create(self, segment_id: int | None = None) -> Segment:
        if segment_id is None:
            segment_id = self.next_id()
        path = self.segment_path(segment_id)
        segment = Segment.open_for_read(segment_id, path)
        segment.open_writer()
        return segment

    def open_existing(self, segment_id: int) -> Segment:
        return Segment.open_for_read(segment_id, self.segment_path(segment_id))

    def disk_bytes(self) -> int:
        total = 0
        for path in self.directory.glob(f"{SEGMENT_PREFIX}*{SEGMENT_SUFFIX}"):
            try:
                total += path.stat().st_size
            except FileNotFoundError:
                continue
        return total

    def remove(self, segment: Segment) -> None:
        segment.unlink()


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(data):
        count = os.write(fd, view[written:])
        if count <= 0:
            raise OSError("short write to segment")
        written += count
