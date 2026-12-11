import os
import shutil
import tempfile
import threading
import unittest

from lsm import LSMStore
from lsm.manifest import CURRENT, MANIFEST_PREFIX, VersionSet
from lsm.sstable import SSTReader, WrongVersionError, write_sst


class TestCaseBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="lsm-test-")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def sst_files(self):
        return [n for n in os.listdir(self.dir) if n.endswith(".sst")]


class TestAtomicVisibility(TestCaseBase):
    def test_edit_is_visible_exactly_once(self):
        """Any snapshot sees each file add/delete fully applied, never half."""
        store = LSMStore(self.dir, memtable_limit=5)
        violations = []
        stop = threading.Event()

        def reader():
            while not stop.is_set():
                with store.snapshot() as snap:
                    numbers = [f.number for f in snap.version.files()]
                    if len(numbers) != len(set(numbers)):
                        violations.append(("duplicate", numbers))
                    for meta in snap.version.files():
                        if not os.path.exists(
                                os.path.join(self.dir, meta.filename)):
                            violations.append(("missing", meta.number))

        threads = [threading.Thread(target=reader) for _ in range(4)]
        for t in threads:
            t.start()
        for i in range(200):
            store.put(f"k{i:05d}", f"v{i}")
        store.flush()
        for _ in range(5):
            store.compact()
        stop.set()
        for t in threads:
            t.join()
        self.assertEqual(violations, [])
        store.close()

    def test_snapshot_isolation_across_compaction(self):
        """Old snapshot reads old version; new reads new; zero mismatches."""
        store = LSMStore(self.dir, memtable_limit=4)
        for i in range(40):
            store.put(f"k{i:04d}", f"old{i}")
        store.flush()
        snap = store.snapshot()
        for i in range(40):
            store.put(f"k{i:04d}", f"new{i}")
        store.flush()
        while store.compact():
            pass
        mismatches = 0
        for i in range(40):
            if store.get(f"k{i:04d}", snapshot=snap) != f"old{i}":
                mismatches += 1
            if store.get(f"k{i:04d}") != f"new{i}":
                mismatches += 1
        snap.release()
        self.assertEqual(mismatches, 0)
        store.close()

    def test_wrong_version_read_is_rejected(self):
        path = os.path.join(self.dir, "000001.sst")
        write_sst(path + ".tmp", path, 1, [("a", "1")])
        with self.assertRaises(WrongVersionError):
            SSTReader(path, expected_number=2)
        self.assertEqual(SSTReader(path, 1).get("a"), "1")


class TestNoResurrection(TestCaseBase):
    def test_deleted_files_never_reappear_after_recovery(self):
        store = LSMStore(self.dir, memtable_limit=4)
        for i in range(40):
            store.put(f"k{i:04d}", f"v{i}")
        store.flush()
        while store.compact():
            pass
        store.close()
        live_after_compact = set(self.sst_files())

        reopened = LSMStore(self.dir)
        resurrected = set(self.sst_files()) - live_after_compact
        self.assertEqual(resurrected, set())
        for i in range(40):
            self.assertEqual(reopened.get(f"k{i:04d}"), f"v{i}")
        reopened.close()

    def test_uncommitted_orphan_sst_is_removed_on_recovery(self):
        store = LSMStore(self.dir, memtable_limit=4)
        for i in range(8):
            store.put(f"k{i:04d}", f"v{i}")
        store.flush()
        store.close()
        # Simulate a crashed compaction: output written, edit never committed.
        orphan = os.path.join(self.dir, "000099.sst")
        write_sst(orphan + ".tmp", orphan, 99, [("ghost", "x")])
        leftover_tmp = orphan + ".tmp"
        open(leftover_tmp, "w").close()

        reopened = LSMStore(self.dir)
        self.assertNotIn("000099.sst", os.listdir(self.dir))
        self.assertFalse(os.path.exists(leftover_tmp))
        self.assertIsNone(reopened.get("ghost"))
        reopened.close()

    def test_gc_keeps_files_pinned_by_snapshot(self):
        store = LSMStore(self.dir, memtable_limit=4)
        for i in range(20):
            store.put(f"k{i:04d}", f"v{i}")
        store.flush()
        snap = store.snapshot()
        pinned = {f.number for f in snap.version.files()}
        while store.compact():
            pass
        on_disk = {int(n[:6]) for n in self.sst_files()}
        self.assertTrue(pinned <= on_disk)
        snap.release()
        store.vs._lock.acquire()
        store.vs._gc_locked()
        store.vs._lock.release()
        on_disk = {int(n[:6]) for n in self.sst_files()}
        live = store.vs.current().file_numbers()
        self.assertEqual(on_disk, live)
        store.close()


class TestManifestRotation(TestCaseBase):
    def test_rotation_is_atomic_and_recovers(self):
        import lsm.manifest as m
        old = m.ROTATE_AFTER_EDITS
        m.ROTATE_AFTER_EDITS = 3
        try:
            store = LSMStore(self.dir, memtable_limit=2)
            for i in range(30):
                store.put(f"k{i:04d}", f"v{i}")
            store.flush()
            store.close()
            manifests = [n for n in os.listdir(self.dir)
                         if n.startswith(MANIFEST_PREFIX)]
            self.assertEqual(len(manifests), 1)
            with open(os.path.join(self.dir, CURRENT)) as fp:
                self.assertEqual(fp.read().strip(), manifests[0])
            reopened = LSMStore(self.dir)
            for i in range(30):
                self.assertEqual(reopened.get(f"k{i:04d}"), f"v{i}")
            reopened.close()
        finally:
            m.ROTATE_AFTER_EDITS = old
