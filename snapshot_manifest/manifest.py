"""Incremental JSON manifest reader.

The verifier must not materialize a large manifest in memory.  This module
parses the top-level array one object at a time and only keeps the unread tail
of the input buffer.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from pathlib import Path
from typing import IO, Any

DEFAULT_CHUNK_SIZE = 1024 * 1024
_ARRAY_KEYS = ("objects", "entries")


class ManifestError(ValueError):
    """Raised when a manifest cannot be parsed as an object array."""


def _skip_ws(text: str, pos: int) -> int:
    length = len(text)
    while pos < length and text[pos] in " \t\r\n":
        pos += 1
    return pos


def _string_end(text: str, pos: int) -> int:
    """Return the index after a JSON string, or -1 when it is incomplete."""
    index = pos + 1
    length = len(text)
    while index < length:
        char = text[index]
        if char == "\\":
            index += 2
        elif char == '"':
            return index + 1
        else:
            index += 1
    return -1


def _array_start(text: str) -> int | None:
    """Locate the first element of the top-level object array."""
    start = _skip_ws(text, 0)
    if start >= len(text):
        return None
    if text[start] == "[":
        return start + 1
    if text[start] != "{":
        raise ManifestError("manifest must be a JSON object or array")

    depth = 1
    expect_key = True
    index = start + 1
    while index < len(text):
        char = text[index]
        if char == '"':
            end = _string_end(text, index)
            if end < 0:
                return None
            if depth == 1 and expect_key:
                try:
                    key = json.loads(text[index:end])
                except json.JSONDecodeError as exc:
                    raise ManifestError(f"invalid manifest key: {exc.msg}") from exc
                cursor = _skip_ws(text, end)
                if cursor >= len(text):
                    return None
                if text[cursor] != ":":
                    raise ManifestError("expected ':' after manifest key")
                cursor = _skip_ws(text, cursor + 1)
                if cursor >= len(text):
                    return None
                if key in _ARRAY_KEYS:
                    if text[cursor] != "[":
                        raise ManifestError(f"manifest field {key!r} must be an array")
                    return cursor + 1
                expect_key = False
            index = end
        elif char in "[{":
            depth += 1
            index += 1
        elif char in "]}":
            depth -= 1
            if depth == 0:
                raise ManifestError("manifest has no 'objects' array")
            index += 1
        else:
            if depth == 1 and char == ",":
                expect_key = True
            elif depth == 1 and char == ":":
                expect_key = False
            index += 1
    return None


def _iter_array(stream: IO[str], chunk_size: int) -> Iterator[dict[str, Any]]:
    decoder = json.JSONDecoder()
    buffer = ""
    eof = False
    start: int | None = None

    while start is None:
        if not eof:
            chunk = stream.read(chunk_size)
            if chunk:
                buffer += chunk
            else:
                eof = True
        if not buffer.strip():
            if eof:
                raise ManifestError("empty manifest")
            continue
        if buffer.startswith("\ufeff"):
            buffer = buffer[1:]
        start = _array_start(buffer)
        if start is None and eof:
            raise ManifestError("manifest has no 'objects' array")

    buffer = buffer[start:]
    pos = 0
    record_index = 0

    while True:
        pos = _skip_ws(buffer, pos)
        if pos >= len(buffer):
            if eof:
                raise ManifestError("manifest array is not closed")
            buffer = buffer[pos:]
            pos = 0
            chunk = stream.read(chunk_size)
            if chunk:
                buffer += chunk
            else:
                eof = True
            continue

        if buffer[pos] == "]":
            return
        if buffer[pos] == ",":
            pos += 1
            continue

        try:
            item, end = decoder.raw_decode(buffer, pos)
        except json.JSONDecodeError as exc:
            if eof:
                raise ManifestError(
                    f"invalid manifest entry at record {record_index}: {exc.msg}"
                ) from exc
            buffer = buffer[pos:]
            pos = 0
            chunk = stream.read(chunk_size)
            if chunk:
                buffer += chunk
            else:
                eof = True
            continue

        if not isinstance(item, dict):
            raise ManifestError(
                f"manifest entry {record_index} must be an object, "
                f"got {type(item).__name__}"
            )
        yield item
        record_index += 1
        pos = end
        if pos > chunk_size * 2:
            buffer = buffer[pos:]
            pos = 0


def _iter_jsonl(stream: IO[str]) -> Iterator[dict[str, Any]]:
    for line_number, line in enumerate(stream, 1):
        if not line.strip():
            continue
        try:
            item = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ManifestError(f"invalid JSONL at line {line_number}: {exc.msg}") from exc
        if not isinstance(item, dict):
            raise ManifestError(
                f"manifest entry at line {line_number} must be an object"
            )
        yield item


def iter_manifest(
    source: str | os.PathLike[str] | IO[str],
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    format: str = "auto",
) -> Iterator[dict[str, Any]]:
    """Yield manifest entries without loading the full file into memory.

    ``source`` may be a path or an open text stream.  ``format`` accepts
    ``auto``, ``json``, or ``jsonl``.  JSON manifests may be either a bare
    array or an object containing an ``objects``/``entries`` array.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")

    owns_stream = isinstance(source, (str, os.PathLike))
    if owns_stream:
        path = Path(source)
        if format == "auto":
            format = "jsonl" if path.suffix.lower() in {".jsonl", ".ndjson"} else "json"
        stream = path.open("r", encoding="utf-8-sig", newline="")
    else:
        stream = source
        name = getattr(source, "name", "")
        if format == "auto":
            format = (
                "jsonl"
                if str(name).lower().endswith((".jsonl", ".ndjson"))
                else "json"
            )

    if format not in {"json", "jsonl"}:
        if owns_stream:
            stream.close()
        raise ValueError("format must be 'auto', 'json', or 'jsonl'")

    try:
        if format == "jsonl":
            yield from _iter_jsonl(stream)
        else:
            yield from _iter_array(stream, chunk_size)
    finally:
        if owns_stream:
            stream.close()
