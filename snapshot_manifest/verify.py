"""Streaming object snapshot manifest verification."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .manifest import DEFAULT_CHUNK_SIZE, iter_manifest

STATUSES = (
    "ok",
    "missing",
    "length_mismatch",
    "replaced",
    "invalid",
    "unsafe_path",
    "unreadable",
)
HASH_CHUNK_SIZE = 1024 * 1024


@dataclass(frozen=True, slots=True)
class Issue:
    """A deterministic, locatable manifest/object mismatch."""

    index: int
    kind: str
    path: str | None = None
    fingerprint: str | None = None
    expected_length: int | None = None
    actual_length: int | None = None
    actual_fingerprint: str | None = None
    detail: str | None = None

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {"index": self.index, "kind": self.kind}
        if self.path is not None:
            result["path"] = self.path
        if self.fingerprint is not None:
            result["fingerprint"] = self.fingerprint
        if self.expected_length is not None:
            result["expected_length"] = self.expected_length
        if self.actual_length is not None:
            result["actual_length"] = self.actual_length
        if self.actual_fingerprint is not None:
            result["actual_fingerprint"] = self.actual_fingerprint
        if self.detail is not None:
            result["detail"] = self.detail
        return result


@dataclass(slots=True)
class VerifyResult:
    summary: dict[str, Any]
    issues: tuple[Issue, ...] = field(default_factory=tuple)
    elapsed_seconds: float = 0.0

    @property
    def healthy(self) -> bool:
        return bool(self.summary["healthy"])

    def to_dict(self) -> dict[str, Any]:
        return {
            "summary": self.summary,
            "issues": [issue.to_dict() for issue in self.issues],
            "elapsed_seconds": round(self.elapsed_seconds, 6),
        }

    def to_json(self) -> str:
        return json.dumps(
            self.to_dict(),
            ensure_ascii=False,
            separators=(",", ":"),
        )


@dataclass(frozen=True, slots=True)
class _Fingerprint:
    algorithm: str
    hexdigest: str

    @property
    def canonical(self) -> str:
        return f"{self.algorithm}:{self.hexdigest}"


@dataclass(frozen=True, slots=True)
class _Checked:
    status: str
    issue: Issue | None = None


def _parse_fingerprint(raw: Any) -> _Fingerprint:
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("fingerprint must be a non-empty string")
    value = raw.strip().lower()
    if ":" in value:
        algorithm, hexdigest = value.split(":", 1)
    else:
        algorithm, hexdigest = "sha256", value
    if algorithm not in hashlib.algorithms_available:
        raise ValueError(f"unsupported fingerprint algorithm {algorithm!r}")
    try:
        digest_size = hashlib.new(algorithm).digest_size
    except ValueError as exc:
        raise ValueError(f"unsupported fingerprint algorithm {algorithm!r}") from exc
    if len(hexdigest) != digest_size * 2:
        raise ValueError(
            f"{algorithm} fingerprint must contain {digest_size * 2} hex characters"
        )
    if any(char not in "0123456789abcdef" for char in hexdigest):
        raise ValueError("fingerprint digest must be hexadecimal")
    return _Fingerprint(algorithm, hexdigest)


def _parse_length(raw: Any) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
        raise ValueError("length must be a non-negative integer")
    return raw


def _hash_file(path: Path, algorithm: str) -> tuple[int, str]:
    digest = hashlib.new(algorithm)
    length = 0
    with path.open("rb", buffering=0) as stream:
        while True:
            chunk = stream.read(HASH_CHUNK_SIZE)
            if not chunk:
                break
            length += len(chunk)
            digest.update(chunk)
    return length, digest.hexdigest()


def _safe_path(root: Path, raw_path: Any) -> Path:
    if not isinstance(raw_path, str) or not raw_path:
        raise ValueError("path must be a non-empty string")
    if "\x00" in raw_path:
        raise ValueError("path must not contain NUL bytes")
    relative = Path(raw_path)
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("path must stay inside the object root")
    return root / relative


def _check_entry(
    entry: dict[str, Any],
    index: int,
    root: Path,
) -> _Checked:
    raw_path = entry.get("path")
    raw_fingerprint = entry.get("fingerprint")
    raw_length = entry.get("length")

    def invalid(detail: str) -> _Checked:
        return _Checked(
            "invalid",
            Issue(
                index=index,
                kind="invalid",
                path=raw_path if isinstance(raw_path, str) else None,
                fingerprint=raw_fingerprint
                if isinstance(raw_fingerprint, str)
                else None,
                detail=detail,
            ),
        )

    try:
        fingerprint = _parse_fingerprint(raw_fingerprint)
    except ValueError as exc:
        return invalid(str(exc))
    try:
        expected_length = _parse_length(raw_length)
    except ValueError as exc:
        return invalid(str(exc))
    try:
        object_path = _safe_path(root, raw_path)
    except ValueError as exc:
        return _Checked(
            "unsafe_path",
            Issue(
                index=index,
                kind="unsafe_path",
                path=raw_path if isinstance(raw_path, str) else None,
                fingerprint=fingerprint.canonical,
                expected_length=expected_length,
                detail=str(exc),
            ),
        )

    try:
        info = object_path.stat()
    except FileNotFoundError:
        return _Checked(
            "missing",
            Issue(
                index=index,
                kind="missing",
                path=raw_path,
                fingerprint=fingerprint.canonical,
                expected_length=expected_length,
            ),
        )
    except OSError as exc:
        return _Checked(
            "unreadable",
            Issue(
                index=index,
                kind="unreadable",
                path=raw_path,
                fingerprint=fingerprint.canonical,
                expected_length=expected_length,
                detail=str(exc),
            ),
        )

    if not stat.S_ISREG(info.st_mode):
        return _Checked(
            "unreadable",
            Issue(
                index=index,
                kind="unreadable",
                path=raw_path,
                fingerprint=fingerprint.canonical,
                expected_length=expected_length,
                detail="object is not a regular file",
            ),
        )

    if info.st_size != expected_length:
        return _Checked(
            "length_mismatch",
            Issue(
                index=index,
                kind="length_mismatch",
                path=raw_path,
                fingerprint=fingerprint.canonical,
                expected_length=expected_length,
                actual_length=info.st_size,
            ),
        )

    try:
        actual_length, actual_hexdigest = _hash_file(
            object_path, fingerprint.algorithm
        )
    except FileNotFoundError:
        return _Checked(
            "missing",
            Issue(
                index=index,
                kind="missing",
                path=raw_path,
                fingerprint=fingerprint.canonical,
                expected_length=expected_length,
            ),
        )
    except OSError as exc:
        return _Checked(
            "unreadable",
            Issue(
                index=index,
                kind="unreadable",
                path=raw_path,
                fingerprint=fingerprint.canonical,
                expected_length=expected_length,
                actual_length=info.st_size,
                detail=str(exc),
            ),
        )

    if actual_hexdigest != fingerprint.hexdigest:
        return _Checked(
            "replaced",
            Issue(
                index=index,
                kind="replaced",
                path=raw_path,
                fingerprint=fingerprint.canonical,
                expected_length=expected_length,
                actual_length=actual_length,
                actual_fingerprint=f"{fingerprint.algorithm}:{actual_hexdigest}",
            ),
        )
    return _Checked("ok")


def _summary(counter: Counter[str], elapsed: float) -> dict[str, Any]:
    total = sum(counter.values())
    invalid = counter["invalid"] + counter["unsafe_path"]
    classified = total - invalid
    issues = total - counter["ok"]
    match_rate = counter["ok"] / total if total else 1.0
    classified_rate = classified / total if total else 1.0
    return {
        "total": total,
        "ok": counter["ok"],
        "missing": counter["missing"],
        "length_mismatch": counter["length_mismatch"],
        "replaced": counter["replaced"],
        "invalid": counter["invalid"],
        "unsafe_path": counter["unsafe_path"],
        "unreadable": counter["unreadable"],
        "issue_count": issues,
        "match_rate": round(match_rate, 6),
        "classified_rate": round(classified_rate, 6),
        "healthy": issues == 0,
        "elapsed_seconds": round(elapsed, 6),
    }


def verify_manifest(
    manifest: str | os.PathLike[str] | Any,
    objects_root: str | os.PathLike[str],
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    collect_issues: bool = True,
    on_issue: Callable[[Issue], None] | None = None,
    manifest_format: str = "auto",
) -> VerifyResult:
    """Verify every manifest entry against files below ``objects_root``.

    Repeated fingerprints are intentionally not deduplicated: every entry is
    matched and reported independently.  A missing object is localized with
    its zero-based manifest index and path.  A same-length content change is
    reported as ``replaced`` rather than ``length_mismatch``.

    Set ``collect_issues=False`` for bounded memory when a callback is used to
    persist issue details.
    """
    root = Path(objects_root).resolve()
    counter: Counter[str] = Counter({status: 0 for status in STATUSES})
    issues: list[Issue] = []
    started = time.perf_counter()

    for index, entry in enumerate(
        iter_manifest(manifest, chunk_size=chunk_size, format=manifest_format)
    ):
        checked = _check_entry(entry, index, root)
        counter[checked.status] += 1
        if checked.issue is not None:
            if on_issue is not None:
                on_issue(checked.issue)
            if collect_issues:
                issues.append(checked.issue)

    elapsed = time.perf_counter() - started
    return VerifyResult(
        summary=_summary(counter, elapsed),
        issues=tuple(issues),
        elapsed_seconds=elapsed,
    )
