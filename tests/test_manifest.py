from __future__ import annotations

import io
import json
import tempfile
import unittest
from pathlib import Path

from snapshot_manifest.manifest import ManifestError, iter_manifest


class ManifestReaderTest(unittest.TestCase):
    def test_reads_object_array_across_tiny_chunks(self) -> None:
        entries = [
            {"path": "a", "fingerprint": "abc", "length": 1},
            {"path": "b", "fingerprint": "def", "length": 2},
        ]
        value = {"version": "1", "objects": entries}
        for chunk_size in (1, 2, 3, 7, 1024):
            with self.subTest(chunk_size=chunk_size):
                stream = io.StringIO(json.dumps(value))
                self.assertEqual(
                    list(
                        iter_manifest(
                            stream, chunk_size=chunk_size, format="json"
                        )
                    ),
                    entries,
                )

    def test_accepts_bare_array_and_entries_alias(self) -> None:
        entries = [{"path": "a"}]
        for text in (
            json.dumps(entries),
            json.dumps({"entries": entries}),
        ):
            with self.subTest(text=text):
                self.assertEqual(
                    list(iter_manifest(io.StringIO(text), format="json")),
                    entries,
                )

    def test_accepts_utf8_bom_on_text_stream(self) -> None:
        text = '\ufeff{"objects":[{"path":"a"}]}'
        self.assertEqual(
            list(iter_manifest(io.StringIO(text), format="json")),
            [{"path": "a"}],
        )

    def test_ignores_nested_objects_key(self) -> None:
        text = json.dumps(
            {
                "metadata": {"objects": "not-an-array"},
                "objects": [{"path": "a", "text": "has ] and } inside"}],
            }
        )
        self.assertEqual(
            list(iter_manifest(io.StringIO(text), chunk_size=2, format="json")),
            [{"path": "a", "text": "has ] and } inside"}],
        )

    def test_reads_jsonl(self) -> None:
        text = '{"path":"a"}\n\n{"path":"b"}\n'
        self.assertEqual(
            list(iter_manifest(io.StringIO(text), format="jsonl")),
            [{"path": "a"}, {"path": "b"}],
        )

    def test_rejects_unclosed_manifest(self) -> None:
        with self.assertRaises(ManifestError):
            list(
                iter_manifest(
                    io.StringIO('{"objects":[{"path":"a"}'),
                    chunk_size=1,
                    format="json",
                )
            )

    def test_reads_from_path(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "manifest.jsonl"
            path.write_text('{"path":"a"}\n', encoding="utf-8")
            self.assertEqual(list(iter_manifest(path)), [{"path": "a"}])


if __name__ == "__main__":
    unittest.main()
