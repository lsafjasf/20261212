"""Deterministic directory fingerprints and file checksums."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

from volume_migration.errors import ChecksumMismatch


CHUNK_SIZE = 1024 * 1024


def sha256_file(path: Path, chunk_size: int = CHUNK_SIZE) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


@dataclass(frozen=True, slots=True)
class DirectoryDigest:
    """Content fingerprint plus the exact ordered file manifest."""

    digest: str
    file_count: int
    total_bytes: int
    entries: tuple[tuple[str, str, int], ...]

    def matches(self, other: "DirectoryDigest") -> bool:
        return (
            self.digest == other.digest
            and self.file_count == other.file_count
            and self.total_bytes == other.total_bytes
            and self.entries == other.entries
        )


def _regular_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for path in sorted(root.rglob("*"), key=lambda item: item.as_posix()):
        if path.is_symlink():
            raise ChecksumMismatch(f"symlink is not supported in volume: {path}")
        if path.is_file():
            files.append(path)
    return files


def digest_directory(root: str | Path) -> DirectoryDigest:
    root_path = Path(root)
    if not root_path.is_dir():
        raise FileNotFoundError(f"volume directory does not exist: {root_path}")

    fingerprint = hashlib.sha256()
    entries: list[tuple[str, str, int]] = []
    total_bytes = 0
    for path in _regular_files(root_path):
        relative = path.relative_to(root_path).as_posix()
        file_digest = sha256_file(path)
        size = path.stat().st_size
        total_bytes += size
        entries.append((relative, file_digest, size))
        fingerprint.update(relative.encode("utf-8"))
        fingerprint.update(b"\0")
        fingerprint.update(file_digest.encode("ascii"))
        fingerprint.update(b"\0")
        fingerprint.update(str(size).encode("ascii"))
        fingerprint.update(b"\n")

    return DirectoryDigest(
        digest=fingerprint.hexdigest(),
        file_count=len(entries),
        total_bytes=total_bytes,
        entries=tuple(entries),
    )


def assert_digest_matches(root: str | Path, expected: DirectoryDigest) -> None:
    actual = digest_directory(root)
    if not actual.matches(expected):
        raise ChecksumMismatch(
            f"directory verification failed for {root}: "
            f"expected {expected.digest}, got {actual.digest}"
        )
