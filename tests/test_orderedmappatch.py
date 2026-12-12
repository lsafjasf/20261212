import unittest

from orderedmappatch import (
    OrderedMap,
    PatchConflictError,
    PatchMissingKeyError,
    PatchRangeError,
    PatchSchemaError,
    apply_patch,
    patched,
)


def make_base():
    return OrderedMap([("a", 1), ("b", 2), ("c", 3)])


class TestApplySemantics(unittest.TestCase):
    def test_set_update_keeps_position(self):
        m = patched(make_base(), [{"op": "set", "key": "b", "value": 20, "version": 1}])
        self.assertEqual(m.snapshot(), [("a", 1), ("b", 20), ("c", 3)])

    def test_set_new_key_appends(self):
        m = patched(make_base(), [{"op": "set", "key": "d", "value": 4, "version": 1}])
        self.assertEqual(m.snapshot(), [("a", 1), ("b", 2), ("c", 3), ("d", 4)])

    def test_delete_removes_key(self):
        m = patched(make_base(), [{"op": "del", "key": "b", "version": 1}])
        self.assertEqual(m.snapshot(), [("a", 1), ("c", 3)])

    def test_move_reorders(self):
        m = patched(make_base(), [{"op": "move", "key": "c", "index": 0}])
        self.assertEqual(m.snapshot(), [("c", 3), ("a", 1), ("b", 2)])

    def test_interleaved_multi_version_same_key(self):
        patch = [
            {"op": "set", "key": "a", "value": 10, "version": 1},
            {"op": "set", "key": "b", "value": 20, "version": 1},
            {"op": "set", "key": "a", "value": 11, "version": 2},
            {"op": "move", "key": "a", "index": 2},
            {"op": "set", "key": "a", "value": 12, "version": 3},
        ]
        m = patched(make_base(), patch)
        self.assertEqual(m.snapshot(), [("b", 20), ("c", 3), ("a", 12)])

    def test_delete_then_readd_appends_at_end(self):
        patch = [
            {"op": "del", "key": "a", "version": 1},
            {"op": "set", "key": "a", "value": 99, "version": 2},
        ]
        m = patched(make_base(), patch)
        self.assertEqual(m.snapshot(), [("b", 2), ("c", 3), ("a", 99)])


class TestErrorLocalization(unittest.TestCase):
    def test_stale_version_rejected_and_located(self):
        patch = [
            {"op": "set", "key": "a", "value": 10, "version": 5},
            {"op": "set", "key": "a", "value": 11, "version": 3},
        ]
        with self.assertRaises(PatchConflictError) as ctx:
            apply_patch(make_base(), patch)
        self.assertEqual(ctx.exception.op_index, 1)
        self.assertEqual(ctx.exception.key, "a")

    def test_stale_version_against_tombstone(self):
        patch = [
            {"op": "del", "key": "a", "version": 4},
            {"op": "set", "key": "a", "value": 1, "version": 4},
        ]
        with self.assertRaises(PatchConflictError) as ctx:
            apply_patch(make_base(), patch)
        self.assertEqual(ctx.exception.op_index, 1)

    def test_del_missing_key_located(self):
        with self.assertRaises(PatchMissingKeyError) as ctx:
            apply_patch(make_base(), [{"op": "del", "key": "zzz", "version": 1}])
        self.assertEqual(ctx.exception.op_index, 0)
        self.assertEqual(ctx.exception.key, "zzz")

    def test_move_out_of_range_located(self):
        with self.assertRaises(PatchRangeError) as ctx:
            apply_patch(make_base(), [{"op": "move", "key": "a", "index": 3}])
        self.assertEqual(ctx.exception.op_index, 0)

    def test_schema_error_located(self):
        patch = [
            {"op": "set", "key": "a", "value": 1, "version": 1},
            {"op": "bogus", "key": "a"},
        ]
        with self.assertRaises(PatchSchemaError) as ctx:
            apply_patch(make_base(), patch)
        self.assertEqual(ctx.exception.op_index, 1)


class TestAtomicity(unittest.TestCase):
    def test_failed_patch_commits_nothing(self):
        m = make_base()
        before = m.snapshot()
        patch = [
            {"op": "set", "key": "a", "value": 10, "version": 1},
            {"op": "del", "key": "b", "version": 1},
            {"op": "set", "key": "c", "value": 30, "version": 1},
            {"op": "del", "key": "ghost", "version": 1},
        ]
        with self.assertRaises(PatchMissingKeyError):
            apply_patch(m, patch)
        self.assertEqual(m.snapshot(), before)

    def test_patched_does_not_mutate_input(self):
        m = make_base()
        before = m.snapshot()
        patched(m, [{"op": "del", "key": "a", "version": 1}])
        self.assertEqual(m.snapshot(), before)


if __name__ == "__main__":
    unittest.main()
