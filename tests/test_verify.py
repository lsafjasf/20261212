from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from snapshot_manifest import verify_manifest


def _fingerprint(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _write_manifest(path: Path, entries: list[dict[str, object]]) -> None:
    path.write_text(json.dumps({"objects": entries}), encoding="utf-8")


class VerifyManifestTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.manifest = self.root / "manifest.json"

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_duplicate_missing_length_and_replacement(self) -> None:
        same = b"same-content\n"
        (self.root / "a").write_bytes(same)
        (self.root / "b").write_bytes(same)
        (self.root / "short").write_bytes(b"abc")
        (self.root / "swapped").write_bytes(b"BBBB")
        entries = [
            {"path": "a", "fingerprint": _fingerprint(same), "length": len(same)},
            {"path": "b", "fingerprint": _fingerprint(same), "length": len(same)},
            {"path": "missing", "fingerprint": _fingerprint(b"x"), "length": 1},
            {"path": "short", "fingerprint": _fingerprint(b"abc"), "length": 9},
            {
                "path": "swapped",
                "fingerprint": _fingerprint(b"AAAA"),
                "length": 4,
            },
        ]
        _write_manifest(self.manifest, entries)

        result = verify_manifest(self.manifest, self.root)

        self.assertEqual(result.summary["total"], 5)
        self.assertEqual(result.summary["ok"], 2)
        self.assertEqual(result.summary["missing"], 1)
        self.assertEqual(result.summary["length_mismatch"], 1)
        self.assertEqual(result.summary["replaced"], 1)
        self.assertEqual(result.summary["classified_rate"], 1.0)
        self.assertFalse(result.healthy)

        issues = {issue.path: issue for issue in result.issues}
        self.assertEqual(issues["missing"].index, 2)
        self.assertEqual(issues["missing"].kind, "missing")
        self.assertEqual(issues["short"].index, 3)
        self.assertEqual(issues["short"].actual_length, 3)
        self.assertEqual(issues["swapped"].index, 4)
        self.assertEqual(issues["swapped"].kind, "replaced")
        self.assertEqual(issues["swapped"].actual_length, 4)
        self.assertNotEqual(
            issues["swapped"].fingerprint,
            issues["swapped"].actual_fingerprint,
        )

    def test_clean_manifest_matches_every_object(self) -> None:
        entries = []
        for index in range(20):
            data = f"payload-{index}\n".encode()
            path = f"objects/{index:03d}.bin"
            (self.root / "objects").mkdir(exist_ok=True)
            (self.root / path).write_bytes(data)
            entries.append(
                {"path": path, "fingerprint": _fingerprint(data), "length": len(data)}
            )
        _write_manifest(self.manifest, entries)

        result = verify_manifest(self.manifest, self.root, chunk_size=1)

        self.assertTrue(result.healthy)
        self.assertEqual(result.summary["ok"], 20)
        self.assertEqual(result.summary["match_rate"], 1.0)
        self.assertEqual(result.issues, ())

    def test_invalid_and_unsafe_entries_are_localized(self) -> None:
        entries = [
            {"path": "a", "fingerprint": "not-a-digest", "length": 1},
            {"path": "../outside", "fingerprint": _fingerprint(b"x"), "length": 1},
            {"path": "bad\u0000path", "fingerprint": _fingerprint(b"x"), "length": 1},
        ]
        _write_manifest(self.manifest, entries)
        result = verify_manifest(self.manifest, self.root)
        self.assertEqual(
            [issue.kind for issue in result.issues],
            ["invalid", "unsafe_path", "unsafe_path"],
        )
        self.assertEqual([issue.index for issue in result.issues], [0, 1, 2])

    def test_issue_callback_avoids_collecting_details(self) -> None:
        entries = [
            {"path": "absent", "fingerprint": _fingerprint(b"x"), "length": 1}
        ]
        _write_manifest(self.manifest, entries)
        seen = []
        result = verify_manifest(
            self.manifest,
            self.root,
            collect_issues=False,
            on_issue=seen.append,
        )
        self.assertEqual(result.issues, ())
        self.assertEqual(len(seen), 1)
        self.assertEqual(seen[0].kind, "missing")

    def test_cli_json_report_has_exit_code_one_on_issues(self) -> None:
        _write_manifest(
            self.manifest,
            [{"path": "absent", "fingerprint": _fingerprint(b"x"), "length": 1}],
        )
        process = subprocess.run(
            [
                sys.executable,
                "-m",
                "snapshot_manifest",
                "verify",
                str(self.manifest),
                "--objects",
                str(self.root),
                "--json",
            ],
            cwd=Path(__file__).resolve().parents[1],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(process.returncode, 1)
        report = json.loads(process.stdout)
        self.assertEqual(report["summary"]["missing"], 1)
        self.assertEqual(report["issues"][0]["path"], "absent")

    def test_cli_report_file_is_valid_json(self) -> None:
        _write_manifest(
            self.manifest,
            [{"path": "absent", "fingerprint": _fingerprint(b"x"), "length": 1}],
        )
        report_path = self.root / "report.json"
        process = subprocess.run(
            [
                sys.executable,
                "-m",
                "snapshot_manifest",
                "verify",
                str(self.manifest),
                "--objects",
                str(self.root),
                "--report",
                str(report_path),
            ],
            cwd=Path(__file__).resolve().parents[1],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(process.returncode, 1)
        report = json.loads(report_path.read_text(encoding="utf-8"))
        self.assertEqual(report["summary"]["missing"], 1)
        self.assertEqual(report["issues"][0]["index"], 0)

    def test_thirty_thousand_small_objects_under_five_seconds(self) -> None:
        entries = []
        data = b"x"
        for index in range(30_000):
            directory = self.root / f"d{index // 1000:02d}"
            directory.mkdir(exist_ok=True)
            path = f"d{index // 1000:02d}/o{index:05d}"
            (self.root / path).write_bytes(data)
            entries.append(
                {"path": path, "fingerprint": _fingerprint(data), "length": 1}
            )
        _write_manifest(self.manifest, entries)

        started = time.perf_counter()
        result = verify_manifest(self.manifest, self.root)
        elapsed = time.perf_counter() - started

        self.assertTrue(result.healthy)
        self.assertEqual(result.summary["ok"], 30_000)
        self.assertLess(elapsed, 5.0)


if __name__ == "__main__":
    unittest.main()
