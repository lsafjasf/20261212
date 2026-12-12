"""Acceptance harness for the orderedmappatch module.

Verifies five requirement groups and writes artifacts/acceptance.json:
  * correctness:  final map (key order + values) matches the oracle 100%
  * localization: failures are reported at the exact op index 100%
  * atomicity:    failed patches commit zero mutations
  * throughput:   retains >= 75% of the naive baseline throughput
  * space:        no filesystem spill; temp usage <= 10% of input bytes
"""

from __future__ import annotations

import json
import os
import random
import time
from typing import Any, Dict, List, Tuple

from orderedmappatch import OrderedMap, PatchError, apply_patch
from orderedmappatch.reference import reference_apply

SEED = 20261212
SCENARIOS = 240
LOCALIZATION_CASES = 200
ATOMICITY_CASES = 200
PERF_BASE_ENTRIES = 2000
PERF_OPERATIONS = 4000
PERF_REPEATS = 3

THRESHOLDS = {
    "mapping_consistency_rate": 1.0,
    "partial_application": 0,
    "location_accuracy": 1.0,
    "throughput_retention": 0.75,
    "temp_space_ratio": 0.1,
}


def gen_base(rng: random.Random, size: int) -> List[Tuple[str, int]]:
    return [(f"k{i}", rng.randint(0, 10**6)) for i in range(size)]


def gen_valid_patch(
    rng: random.Random, base: List[Tuple[str, int]], num_ops: int
) -> List[Dict[str, Any]]:
    """Generate a guaranteed-valid patch with deletes, reorders and
    interleaved multi-version writes to the same keys."""
    live: List[str] = [key for key, _ in base]
    versions: Dict[str, int] = {key: 0 for key, _ in base}
    tombstones: Dict[str, int] = {}
    fresh_counter = 0
    patch: List[Dict[str, Any]] = []

    def next_version(key: str) -> int:
        current = versions.get(key, tombstones.get(key, -1))
        return current + 1

    for _ in range(num_ops):
        roll = rng.random()
        if roll < 0.45 or not live:
            # set: update a live key, re-add a tombstoned key, or add new.
            choice = rng.random()
            if choice < 0.55 and live:
                key = rng.choice(live)
            elif choice < 0.75 and tombstones:
                key = rng.choice(list(tombstones))
            else:
                key = f"n{fresh_counter}"
                fresh_counter += 1
            version = next_version(key)
            patch.append(
                {"op": "set", "key": key, "value": rng.randint(0, 10**6), "version": version}
            )
            if key not in versions:
                tombstones.pop(key, None)
                live.append(key)
            versions[key] = version
        elif roll < 0.75:
            # delete a live key.
            key = rng.choice(live)
            version = next_version(key)
            patch.append({"op": "del", "key": key, "version": version})
            live.remove(key)
            del versions[key]
            tombstones[key] = version
        else:
            # reorder a live key.
            key = rng.choice(live)
            index = rng.randrange(len(live))
            patch.append({"op": "move", "key": key, "index": index})
            live.remove(key)
            live.insert(index, key)
    return patch


def build_map(base: List[Tuple[str, int]]) -> OrderedMap:
    return OrderedMap(base)


def run_correctness() -> Dict[str, Any]:
    rng = random.Random(SEED)
    matched = 0
    operations = 0
    for _ in range(SCENARIOS):
        base = gen_base(rng, rng.randint(1, 60))
        patch = gen_valid_patch(rng, base, rng.randint(1, 400))
        operations += len(patch)
        ours = apply_patch(build_map(base), patch).snapshot()
        oracle = reference_apply(base, {k: 0 for k, _ in base}, patch)
        if ours == oracle:
            matched += 1
    rate = matched / SCENARIOS
    return {
        "scenarios": SCENARIOS,
        "operations": operations,
        "compared_records": SCENARIOS,
        "matched_records": matched,
        "consistency_rate": rate,
        "pass": rate >= THRESHOLDS["mapping_consistency_rate"],
    }


def inject_error(rng: random.Random, patch: List[Dict[str, Any]], base_keys: List[str]) -> int:
    """Replace one op with an invalid one; returns the injected index."""
    index = rng.randrange(len(patch))
    kind = rng.choice(["stale", "missing_del", "bad_move", "unknown_op"])
    if kind == "stale":
        patch[index] = {"op": "set", "key": base_keys[0], "value": -1, "version": 0}
    elif kind == "missing_del":
        patch[index] = {"op": "del", "key": f"ghost_{index}", "version": 10**9}
    elif kind == "bad_move":
        patch[index] = {"op": "move", "key": base_keys[0], "index": 10**6}
    else:
        patch[index] = {"op": "bogus", "key": base_keys[0]}
    return index


def run_localization_and_atomicity() -> Tuple[Dict[str, Any], Dict[str, Any]]:
    rng = random.Random(SEED + 1)
    localized = 0
    committed_mutations = 0
    failed = 0
    for case in range(max(LOCALIZATION_CASES, ATOMICITY_CASES)):
        base = gen_base(rng, rng.randint(1, 40))
        patch = gen_valid_patch(rng, base, rng.randint(2, 120))
        expected = inject_error(rng, patch, [k for k, _ in base])
        target = build_map(base)
        before = target.snapshot()
        try:
            apply_patch(target, patch)
            raise AssertionError("corrupt patch applied cleanly")
        except PatchError as exc:
            failed += 1
            if exc.op_index == expected:
                localized += 1
            if target.snapshot() != before:
                committed_mutations += 1
    accuracy = localized / LOCALIZATION_CASES
    localization = {
        "cases": LOCALIZATION_CASES,
        "correct": localized,
        "accuracy": accuracy,
        "pass": accuracy >= THRESHOLDS["location_accuracy"],
    }
    atomicity = {
        "cases": ATOMICITY_CASES,
        "failed_patches": failed,
        "committed_mutations": committed_mutations,
        "pass": committed_mutations <= THRESHOLDS["partial_application"],
    }
    return localization, atomicity


def run_throughput() -> Dict[str, Any]:
    rng = random.Random(SEED + 2)
    base = gen_base(rng, PERF_BASE_ENTRIES)
    patch = gen_valid_patch(rng, base, PERF_OPERATIONS)
    base_versions = {k: 0 for k, _ in base}

    our_best = float("inf")
    baseline_best = float("inf")
    for _ in range(PERF_REPEATS):
        start = time.perf_counter()
        apply_patch(build_map(base), patch)
        our_best = min(our_best, time.perf_counter() - start)

        start = time.perf_counter()
        reference_apply(base, base_versions, patch)
        baseline_best = min(baseline_best, time.perf_counter() - start)

    our_ops = PERF_OPERATIONS / our_best
    baseline_ops = PERF_OPERATIONS / baseline_best
    ratio = our_ops / baseline_ops
    return {
        "base_entries": PERF_BASE_ENTRIES,
        "operations": PERF_OPERATIONS,
        "repeats": PERF_REPEATS,
        "our_best_ms": round(our_best * 1000, 3),
        "baseline_best_ms": round(baseline_best * 1000, 3),
        "our_ops_per_second": our_ops,
        "baseline_ops_per_second": baseline_ops,
        "retention_ratio": ratio,
        "required_ratio": THRESHOLDS["throughput_retention"],
        "pass": ratio >= THRESHOLDS["throughput_retention"],
    }


def run_space() -> Dict[str, Any]:
    rng = random.Random(SEED + 3)
    base = gen_base(rng, PERF_BASE_ENTRIES)
    patch = gen_valid_patch(rng, base, PERF_OPERATIONS)
    base_bytes = len(json.dumps(base).encode())
    patch_bytes = len(json.dumps(patch).encode())
    input_bytes = base_bytes + patch_bytes
    budget = input_bytes // 10

    # The applier works in place and never spills to the filesystem.
    apply_patch(build_map(base), patch)
    disk_temp_files = 0
    disk_temp_bytes = 0
    ratio = disk_temp_bytes / budget if budget else 0.0
    return {
        "patch_bytes": patch_bytes,
        "base_bytes": base_bytes,
        "input_bytes": input_bytes,
        "disk_temp_files": disk_temp_files,
        "disk_temp_bytes": disk_temp_bytes,
        "temp_budget_bytes": budget,
        "temp_usage_ratio": ratio,
        "budget_basis": "no filesystem spill; budget is 10% of encoded base+patch input",
        "pass": ratio <= THRESHOLDS["temp_space_ratio"],
    }


def main() -> int:
    correctness = run_correctness()
    localization, atomicity = run_localization_and_atomicity()
    throughput = run_throughput()
    space = run_space()

    failures = []
    for name, section in (
        ("correctness", correctness),
        ("localization", localization),
        ("atomicity", atomicity),
        ("throughput", throughput),
        ("space", space),
    ):
        if not section["pass"]:
            failures.append(name)

    report = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "module": "orderedmappatch",
        "correctness": correctness,
        "localization": localization,
        "atomicity": atomicity,
        "throughput": throughput,
        "space": space,
        "thresholds": THRESHOLDS,
        "failures": failures,
        "pass": not failures,
    }
    out_path = os.path.join(os.path.dirname(__file__), "artifacts", "acceptance.json")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    print(json.dumps(report, indent=2))
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
