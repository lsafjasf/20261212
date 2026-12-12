from __future__ import annotations

import random
import tempfile
import unittest
from pathlib import Path

from suffix_table import (
    CORRUPTION_KINDS,
    SuffixLookupTable,
    SuffixTableError,
    inject_corruption,
    make_corpus,
    reference_interval,
)
from suffix_table.reference import brute_suffix_array, random_pattern


def save_table(table: SuffixLookupTable, directory: Path, name: str = "table.slt") -> Path:
    path = directory / name
    table.save(path)
    return path


class SuffixArrayTests(unittest.TestCase):
    def assert_sa_matches_brute(self, data: bytes) -> None:
        table = SuffixLookupTable.build(data, block_size=16)
        expected = brute_suffix_array(data)
        self.assertEqual(list(table.sa), expected)
        expected_rank = [0] * len(data)
        for rank, position in enumerate(expected):
            expected_rank[position] = rank
        self.assertEqual(
            [table.rank[position] for position in range(len(data))],
            expected_rank,
        )

    def test_small_cases_match_brute_force(self) -> None:
        cases = [
            b"a",
            b"aa",
            b"ab",
            b"ba",
            b"abracadabra",
            b"aaaaaaaaaaaaaaaa",
            bytes(range(1, 33)),
            b"the quick brown fox jumps over the lazy dog",
        ]
        for data in cases:
            with self.subTest(data=data):
                self.assert_sa_matches_brute(data)

    def test_random_corpora_match_brute_force(self) -> None:
        rng = random.Random(20261212)
        alphabets = (b"ab", b"abc", b"abcd", b"abcdefgh")
        for seed in range(40):
            rng.seed(1000 + seed)
            alphabet = alphabets[seed % len(alphabets)]
            length = rng.randint(1, 220)
            data = bytes(rng.choice(alphabet) for _ in range(length))
            with self.subTest(seed=seed):
                self.assert_sa_matches_brute(data)

    def test_empty_corpus_rejected(self) -> None:
        with self.assertRaises(SuffixTableError):
            SuffixLookupTable.build(b"")


class HealthyQueryTests(unittest.TestCase):
    def test_queries_match_full_reference(self) -> None:
        rng = random.Random(424242)
        for scenario in range(80):
            data = make_corpus(rng.randint(1, 900), seed=9000 + scenario)
            table = SuffixLookupTable.build(data, block_size=rng.choice((8, 16, 64, 256)))
            patterns = [b"", b"a", b"e", b" ", b"alpha", b"suffix", b"terminator"]
            patterns.extend(random_pattern(data, rng, max_length=20) for _ in range(20))
            for pattern in patterns:
                with self.subTest(scenario=scenario, pattern=pattern[:24]):
                    result = table.lookup_interval(pattern)
                    lo, hi, expected_starts = reference_interval(data, pattern)
                    self.assertEqual((result.lo, result.hi), (lo, hi))
                    self.assertEqual(result.starts, expected_starts)
                    self.assertTrue(result.safe)

    def test_empty_pattern_returns_all_ranks_in_sa_order(self) -> None:
        data = b"banana banana"
        table = SuffixLookupTable.build(data)
        result = table.lookup_interval(b"")
        self.assertEqual(result.starts, tuple(table.sa))
        self.assertEqual(result.count if hasattr(result, "count") else len(result.starts), len(data))


class PersistenceTests(unittest.TestCase):
    def test_save_and_load_round_trip(self) -> None:
        data = make_corpus(3000, seed=77)
        table = SuffixLookupTable.build(data, block_size=64)
        with tempfile.TemporaryDirectory() as temporary:
            path = save_table(table, Path(temporary))
            loaded = SuffixLookupTable.load(path)
            self.assertEqual(loaded.text, data)
            self.assertEqual(list(loaded.sa), list(table.sa))
            self.assertEqual(list(loaded.rank), list(table.rank))
            self.assertEqual(len(loaded.segments), table.block_count)
            for pattern in (b"a", b"rank", b"reference", b"zzz"):
                self.assertEqual(
                    loaded.lookup_interval(pattern).starts,
                    table.lookup_interval(pattern).starts,
                )

    def test_load_rejects_bad_magic(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "bad.slt"
            path.write_bytes(b"NOPE" + b"\0" * 200)
            with self.assertRaises(SuffixTableError):
                SuffixLookupTable.load(path)

    def test_load_rejects_truncated_file(self) -> None:
        data = make_corpus(500, seed=88)
        with tempfile.TemporaryDirectory() as temporary:
            path = save_table(SuffixLookupTable.build(data), Path(temporary))
            truncated = Path(temporary) / "truncated.slt"
            truncated.write_bytes(path.read_bytes()[: path.stat().st_size // 2])
            with self.assertRaises(SuffixTableError):
                SuffixLookupTable.load(truncated)

    def test_invalid_interval_raises(self) -> None:
        table = SuffixLookupTable.build(b"abcdef")
        with self.assertRaises(SuffixTableError):
            table.validate_interval(2, 1)
        with self.assertRaises(SuffixTableError):
            table.validate_interval(-1, 3)
        with self.assertRaises(SuffixTableError):
            table.validate_interval(0, 7)

class LocalValidationTests(unittest.TestCase):
    block_size = 64

    def build_corrupted_case(
        self,
        temporary: Path,
        kind: str,
        seed: int,
        size: int = 1400,
        **injection_kwargs: object,
    ) -> tuple[bytes, SuffixLookupTable, Path, SuffixLookupTable, object]:
        data = make_corpus(size, seed=7000 + seed)
        healthy = SuffixLookupTable.build(data, block_size=self.block_size)
        healthy_path = temporary / f"healthy-{kind}-{seed}.slt"
        healthy.save(healthy_path)
        corrupted_path = temporary / f"corrupt-{kind}-{seed}.slt"
        corrupted_path.write_bytes(healthy_path.read_bytes())
        case = inject_corruption(corrupted_path, kind, seed=seed, **injection_kwargs)
        corrupted = SuffixLookupTable.load(corrupted_path)
        return data, healthy, healthy_path, corrupted, case

    def damage_interval(self, corrupted: SuffixLookupTable, case: object) -> tuple[int, int]:
        if case.kind == "missing_terminator":
            segment = corrupted.segments[case.rank // corrupted.block_size]
            return segment.start, segment.end
        return case.rank, case.rank + 1

    def test_each_corruption_is_localized_100_percent(self) -> None:
        total = 0
        with tempfile.TemporaryDirectory() as temporary_name:
            temporary = Path(temporary_name)
            for kind in CORRUPTION_KINDS:
                for seed in range(25):
                    with self.subTest(kind=kind, seed=seed):
                        _, _, _, corrupted, case = self.build_corrupted_case(
                            temporary, kind, seed
                        )
                        lo, hi = self.damage_interval(corrupted, case)
                        report = corrupted.validate_interval(lo, hi)
                        self.assertEqual(len(report.corruptions), 1)
                        found = report.corruptions[0]
                        self.assertEqual(found.kind, kind)
                        self.assertEqual(found.offset, case.offset)
                        total += 1
        self.assertEqual(total, 75)

    def test_known_error_interval_returns_zero_results(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_name:
            temporary = Path(temporary_name)
            for kind in CORRUPTION_KINDS:
                for seed in range(20):
                    with self.subTest(kind=kind, seed=seed):
                        _, _, _, corrupted, case = self.build_corrupted_case(
                            temporary, kind, seed
                        )
                        lo, hi = self.damage_interval(corrupted, case)
                        result = corrupted.query_rank_interval(lo, hi)
                        self.assertEqual(result.starts, ())
                        self.assertEqual(len(result.corruptions), 1)
                        self.assertFalse(result.safe)

    def test_corruption_outside_local_interval_does_not_change_results(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_name:
            temporary = Path(temporary_name)
            for kind in CORRUPTION_KINDS:
                _, _, _, corrupted, case = self.build_corrupted_case(temporary, kind, 11)
                damaged_segment = case.rank // corrupted.block_size
                outside_index = (damaged_segment + 3) % corrupted.block_count
                segment = corrupted.segments[outside_index]
                report = corrupted.validate_interval(segment.start, segment.end)
                self.assertTrue(report.ok)
                result = corrupted.query_rank_interval(segment.start, segment.end)
                self.assertEqual(result.starts, tuple(corrupted.sa[segment.start:segment.end]))

    def test_pattern_query_on_corrupt_interval_is_suppressed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_name:
            temporary = Path(temporary_name)
            data, _healthy, _healthy_path, corrupted, duplicate_case = self.build_corrupted_case(
                temporary,
                "duplicate_suffix",
                12,
                rank=10,
                source_rank=11,
            )
            source_position = int(duplicate_case.actual)
            pattern = data[source_position : source_position + 8]
            interval_lo, interval_hi = corrupted.rank_interval(pattern)
            self.assertTrue(interval_lo <= duplicate_case.rank < interval_hi)
            result = corrupted.lookup_interval(pattern)
            self.assertEqual(result.starts, ())
            self.assertEqual(result.corruptions[0].kind, "duplicate_suffix")

            for kind in ("out_of_bounds_rank", "missing_terminator"):
                _, _, _, corrupted_other, case_other = self.build_corrupted_case(
                    temporary, kind, 13
                )
                result = corrupted_other.lookup_interval(b"", validate=True)
                self.assertEqual(result.starts, ())
                self.assertEqual(result.corruptions[0].offset, case_other.offset)

    def test_mixed_corruptions_are_all_reported(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_name:
            temporary = Path(temporary_name)
            data = make_corpus(2048, seed=999)
            healthy_path = temporary / "mixed.slt"
            SuffixLookupTable.build(data, block_size=64).save(healthy_path)
            mixed_path = temporary / "mixed-corrupt.slt"
            mixed_path.write_bytes(healthy_path.read_bytes())
            duplicate = inject_corruption(mixed_path, "duplicate_suffix", seed=1, rank=10)
            out_of_bounds = inject_corruption(
                mixed_path, "out_of_bounds_rank", seed=2, rank=500
            )
            missing = inject_corruption(
                mixed_path, "missing_terminator", seed=3, segment_index=2
            )
            corrupted = SuffixLookupTable.load(mixed_path)
            report = corrupted.validate_interval(0, corrupted.count)
            locations = {(item.kind, item.offset) for item in report.corruptions}
            self.assertIn(("duplicate_suffix", duplicate.offset), locations)
            self.assertIn(("out_of_bounds_rank", out_of_bounds.offset), locations)
            self.assertIn(("missing_terminator", missing.offset), locations)
            result = corrupted.lookup_interval(b"")
            self.assertEqual(result.starts, ())
            self.assertEqual(len(result.corruptions), 3)


class HighlyRepetitiveSuffixArrayTests(unittest.TestCase):
    def test_highly_repetitive_corpus(self) -> None:
        data = (b"abracadabra" * 200 + b"aaaaaaaa" * 500)[:5000]
        table = SuffixLookupTable.build(data, block_size=128)
        self.assertEqual(list(table.sa), brute_suffix_array(data))
        for pattern in (b"a", b"ab", b"abra", b"abracadabra", b"z"):
            _, _, expected = reference_interval(data, pattern)
            self.assertEqual(table.lookup_interval(pattern).starts, expected)


if __name__ == "__main__":
    unittest.main()
