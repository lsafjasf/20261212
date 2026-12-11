import os
import struct
import unittest
import zlib

from replpipe.errors import CorruptRecordError, DuplicatePayloadError, GapError
from replpipe.hwm import INITIAL_LSN
from replpipe.log import HEADER, MAGIC, CommitLog


class CommitLogTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = f"/tmp/replpipe-test-log-{os.getpid()}-{id(self)}"

    def tearDown(self) -> None:
        import shutil

        shutil.rmtree(self.dir, ignore_errors=True)

    def test_append_and_read(self) -> None:
        with CommitLog(self.dir, fsync=False) as log:
            self.assertEqual(log.last_lsn, INITIAL_LSN)
            for lsn in range(5):
                self.assertTrue(log.append(lsn, f"p{lsn}".encode()))
            self.assertEqual(log.last_lsn, 4)
            self.assertEqual(log.read(3), b"p3")
            self.assertEqual(
                list(log.iter_records(2)), [(2, b"p2"), (3, b"p3"), (4, b"p4")]
            )

    def test_idempotent_append(self) -> None:
        with CommitLog(self.dir, fsync=False) as log:
            log.append(0, b"same")
            self.assertFalse(log.append(0, b"same"))
        with CommitLog(self.dir, fsync=False) as reopened:
            self.assertEqual(reopened.last_lsn, 0)
            self.assertFalse(reopened.append(0, b"same"))

    def test_duplicate_lsn_with_new_payload_rejected(self) -> None:
        with CommitLog(self.dir, fsync=False) as log:
            log.append(0, b"first")
            with self.assertRaises(DuplicatePayloadError):
                log.append(0, b"second")

    def test_gap_rejected(self) -> None:
        with CommitLog(self.dir, fsync=False) as log:
            with self.assertRaises(GapError):
                log.append(5, b"jump")

    def test_recovers_after_reopen(self) -> None:
        with CommitLog(self.dir, fsync=False) as log:
            log.append(0, b"a")
            log.append(1, b"b")
        with CommitLog(self.dir, fsync=False) as reopened:
            self.assertEqual(reopened.last_lsn, 1)
            self.assertTrue(reopened.append(2, b"c"))

    def test_corrupt_payload_detected(self) -> None:
        with CommitLog(self.dir, fsync=False) as log:
            log.append(0, b"abc")
        file_path = os.path.join(self.dir, "commit.log")
        with open(file_path, "r+b") as handle:
            handle.seek(HEADER.size)
            handle.write(b"XYZ")
        with self.assertRaises(CorruptRecordError):
            CommitLog(self.dir, fsync=False)

    def test_truncated_tail_detected(self) -> None:
        with CommitLog(self.dir, fsync=False) as log:
            log.append(0, b"payload")
        file_path = os.path.join(self.dir, "commit.log")
        size = os.path.getsize(file_path)
        os.truncate(file_path, size - 2)
        with self.assertRaises(CorruptRecordError):
            CommitLog(self.dir, fsync=False)

    def test_frame_format(self) -> None:
        with CommitLog(self.dir, fsync=False) as log:
            log.append(0, b"hi")
        with open(os.path.join(self.dir, "commit.log"), "rb") as handle:
            magic, lsn, length, checksum = HEADER.unpack(handle.read(HEADER.size))
        self.assertEqual(magic, MAGIC)
        self.assertEqual((lsn, length), (0, 2))
        self.assertEqual(checksum, zlib.crc32(b"hi"))


if __name__ == "__main__":
    unittest.main()
