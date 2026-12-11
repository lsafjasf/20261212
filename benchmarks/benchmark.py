#!/usr/bin/env python3
"""Repeatable manifest verification benchmark with synthetic objects."""

from __future__ import annotations

import argparse
import hashlib
import json
import resource
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from snapshot_manifest import verify_manifest


def _fingerprint(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _write_manifest(path: Path, entries: int) -> dict[str, int]:
    expected = {
        "total": entries,
        "missing": 0,
        "length_mismatch": 0,
        "replaced": 0,
    }
    path.write_text('{"version":1,"objects":[', encoding="utf-8")
    good = b"duplicate-payload\n"
    other = b"replacement-payload\n"
    good_fingerprint = _fingerprint(good)
    other_fingerprint = _fingerprint(other)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        for index in range(entries):
            kind = index % 1000
            if kind == 0:
                expected["missing"] += 1
                item = {
                    "path": f"missing/{index:08d}.bin",
                    "fingerprint": good_fingerprint,
                    "length": len(good),
                }
            elif kind == 1:
                expected["length_mismatch"] += 1
                item = {
                    "path": f"length/{index:08d}.bin",
                    "fingerprint": good_fingerprint,
                    "length": len(good) + 10,
                }
            elif kind == 2:
                expected["replaced"] += 1
                item = {
                    "path": f"replace/{index:08d}.bin",
                    "fingerprint": other_fingerprint,
                    "length": len(good),
                }
            else:
                item = {
                    "path": f"good/{index:08d}.bin",
                    "fingerprint": good_fingerprint,
                    "length": len(good),
                }
            if index:
                stream.write(",")
            json.dump(item, stream, separators=(",", ":"))
        stream.write("]}\n")
    return expected


def _create_objects(root: Path, entries: int) -> None:
    good = b"duplicate-payload\n"
    other = b"replacement-payload\n"
    for index in range(entries):
        kind = index % 1000
        if kind == 0:
            continue
        if kind == 1:
            path = root / "length" / f"{index:08d}.bin"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(good[:-3])
        elif kind == 2:
            path = root / "replace" / f"{index:08d}.bin"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(other[: len(good)])
        else:
            path = root / "good" / f"{index:08d}.bin"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(good)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--entries", type=int, default=100_000)
    parser.add_argument("--mode", choices=("cli", "api"), default="cli")
    parser.add_argument("--max-seconds", type=float, default=5.0)
    parser.add_argument("--max-memory-mb", type=float, default=256.0)
    args = parser.parse_args()
    if args.entries <= 0:
        parser.error("--entries must be positive")

    with tempfile.TemporaryDirectory(prefix="snapshot-benchmark-") as directory:
        root = Path(directory)
        manifest = root / "manifest.json"
        expected = _write_manifest(manifest, args.entries)
        _create_objects(root, args.entries)

        if args.mode == "api":
            started = time.perf_counter()
            result = verify_manifest(manifest, root)
            elapsed = time.perf_counter() - started
            peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
            summary = result.summary
        else:
            command = [
                sys.executable,
                "-m",
                "snapshot_manifest",
                "verify",
                str(manifest),
                "--objects",
                str(root),
                "--json",
            ]
            started = time.perf_counter()
            process = subprocess.run(
                command,
                cwd=Path(__file__).resolve().parents[1],
                check=False,
                capture_output=True,
                text=True,
            )
            elapsed = time.perf_counter() - started
            peak_mb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024
            if process.returncode not in (0, 1):
                print(process.stderr, file=sys.stderr)
                return 1
            summary = json.loads(process.stdout)["summary"]

    report = {
        "mode": args.mode,
        "entries": args.entries,
        "elapsed_seconds": round(elapsed, 6),
        "entries_per_second": round(args.entries / elapsed, 2),
        "peak_rss_mb": round(peak_mb, 2),
        "summary": summary,
        "expected_anomalies": expected,
    }
    print(json.dumps(report, indent=2))

    accurate = all(
        summary[key] == value
        for key, value in expected.items()
        if key != "total"
    )
    healthy_limits = (
        elapsed <= args.max_seconds
        and peak_mb <= args.max_memory_mb
        and accurate
    )
    if not healthy_limits:
        print("benchmark limits or anomaly counts failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
