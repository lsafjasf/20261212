import unittest

from string_pool import (
    CycleError,
    DanglingReferenceError,
    PLACEHOLDER,
    StringPool,
)


class TestDuplicates(unittest.TestCase):
    def test_duplicate_content_independent_ids(self):
        pool = StringPool()
        pool.load({"a": "hello", "b": "hello", "c": "hello"})
        self.assertEqual(len(pool), 3)
        for eid in ("a", "b", "c"):
            self.assertEqual(pool.resolve(eid), "hello")

    def test_duplicate_id_recorded_as_conflict(self):
        pool = StringPool()
        pool.add("x", "first")
        pool.add("x", "second")
        self.assertEqual(pool.resolve("x"), "second")
        self.assertEqual(pool.conflicts, ["x"])


class TestCrossReferences(unittest.TestCase):
    def test_simple_reference(self):
        pool = StringPool()
        pool.load({"name": "world", "greet": "hello ${name}!"})
        self.assertEqual(pool.resolve("greet"), "hello world!")

    def test_transitive_reference(self):
        pool = StringPool()
        pool.load({
            "a": "A",
            "b": "[${a}]",
            "c": "<${b}>",
            "d": "${c}${c}",
        })
        self.assertEqual(pool.resolve("d"), "<[A]><[A]>")

    def test_diamond_reference(self):
        pool = StringPool()
        pool.load({
            "base": "X",
            "l": "${base}L",
            "r": "${base}R",
            "top": "${l}${r}",
        })
        self.assertEqual(pool.resolve("top"), "XLXR")

    def test_cycle_detected(self):
        pool = StringPool()
        pool.load({"a": "${b}", "b": "${c}", "c": "${a}"})
        with self.assertRaises(CycleError):
            pool.resolve("a")
        self.assertFalse(pool.is_healthy("a"))

    def test_self_cycle_detected(self):
        pool = StringPool()
        pool.add("s", "${s}")
        with self.assertRaises(CycleError):
            pool.resolve("s")


class TestRestoration(unittest.TestCase):
    def test_escape_round_trip(self):
        pool = StringPool()
        pool.add("lit", "price: $${usd} and $${eur}")
        self.assertEqual(pool.resolve("lit"), "price: ${usd} and ${eur}")

    def test_plain_text_untouched(self):
        samples = [
            "plain text",
            "with $ dollar signs $$ everywhere",
            "braces { } {not-a-ref} ${ }",
            "unicode: 你好，世界 🌍",
            "newlines\nand\ttabs",
            "",
        ]
        pool = StringPool()
        for i, text in enumerate(samples):
            pool.add(f"t{i}", text)
        for i, text in enumerate(samples):
            self.assertEqual(pool.resolve(f"t{i}"), text)

    def test_mixed_escape_and_ref(self):
        pool = StringPool()
        pool.load({
            "v": "42",
            "m": "$${v}=${v}",
        })
        self.assertEqual(pool.resolve("m"), "${v}=42")


class TestDanglingReferences(unittest.TestCase):
    def setUp(self):
        self.pool = StringPool()
        self.pool.load({
            "ok": "fine",
            "uses_ok": "say ${ok}",
            "uses_ghost": "say ${ghost}",
            "nested": "wrap ${uses_ghost}",
            "multi": "${g1} and ${g2} and ${ok}",
        })

    def test_detection_recall(self):
        dangling = self.pool.dangling_references()
        self.assertEqual(dangling, {
            "uses_ghost": ["ghost"],
            "multi": ["g1", "g2"],
        })

    def test_resolve_raises_with_missing_list(self):
        with self.assertRaises(DanglingReferenceError) as ctx:
            self.pool.resolve("multi")
        self.assertEqual(ctx.exception.missing, ["g1", "g2"])

    def test_transitive_unhealthy(self):
        self.assertFalse(self.pool.is_healthy("nested"))
        self.assertFalse(self.pool.is_healthy("uses_ghost"))
        self.assertTrue(self.pool.is_healthy("uses_ok"))
        self.assertTrue(self.pool.is_healthy("ok"))

    def test_partial_resolution(self):
        text, missing = self.pool.resolve_partial("nested")
        self.assertEqual(text, "wrap say " + PLACEHOLDER.format("ghost"))
        self.assertEqual(missing, ["ghost"])

    def test_partial_multi_missing(self):
        text, missing = self.pool.resolve_partial("multi")
        self.assertEqual(
            text,
            PLACEHOLDER.format("g1") + " and "
            + PLACEHOLDER.format("g2") + " and fine",
        )
        self.assertEqual(missing, ["g1", "g2"])

    def test_partial_on_healthy_entry(self):
        text, missing = self.pool.resolve_partial("uses_ok")
        self.assertEqual(text, "say fine")
        self.assertEqual(missing, [])

    def test_missing_root_itself(self):
        text, missing = self.pool.resolve_partial("nope")
        self.assertEqual(text, PLACEHOLDER.format("nope"))
        self.assertEqual(missing, ["nope"])


class TestHealthReport(unittest.TestCase):
    def test_healthy_strings_independently_readable(self):
        pool = StringPool()
        pool.load({
            "root": "R",
            "mid": "${root}M",
            "leaf": "${mid}L",
            "broken": "${void}",
        })
        healthy = pool.healthy_ids()
        self.assertEqual(healthy, ["leaf", "mid", "root"])
        for eid in healthy:
            self.assertIsInstance(pool.resolve(eid), str)

    def test_report_shape(self):
        pool = StringPool()
        pool.load({"a": "1", "b": "${lost}"})
        report = pool.report()
        self.assertEqual(report["total"], 2)
        self.assertEqual(report["dangling"], {"b": ["lost"]})
        self.assertEqual(report["dangling_count"], 1)
        self.assertEqual(report["healthy"], ["a"])
        self.assertEqual(report["conflicts"], [])


if __name__ == "__main__":
    unittest.main()
