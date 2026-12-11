"""Sorted string table: immutable KV file with a self-identifying header.

Every read verifies the on-disk header's file number against the number
the pinning version expects, so a wrong-version file can never be read
silently (e.g. after a name reuse bug or a stale path).
"""
from __future__ import annotations

import json
import os


class WrongVersionError(RuntimeError):
    pass


def write_sst(tmp_path: str, final_path: str, number: int,
              items: list[tuple[str, str]]) -> int:
    """Write items (sorted by key) atomically; returns file size in bytes."""
    with open(tmp_path, "w") as fp:
        fp.write(json.dumps({"file": number, "count": len(items)}) + "\n")
        for key, value in items:
            fp.write(json.dumps([key, value]) + "\n")
        fp.flush()
        os.fsync(fp.fileno())
    os.rename(tmp_path, final_path)
    return os.path.getsize(final_path)


class SSTReader:
    __slots__ = ("number", "data")

    def __init__(self, path: str, expected_number: int):
        data: dict[str, str] = {}
        with open(path) as fp:
            header = json.loads(fp.readline())
            if header["file"] != expected_number:
                raise WrongVersionError(
                    f"{path}: expected file {expected_number}, "
                    f"found {header['file']}")
            for line in fp:
                key, value = json.loads(line)
                data[key] = value
        self.number = expected_number
        self.data = data

    def get(self, key: str):
        return self.data.get(key)
