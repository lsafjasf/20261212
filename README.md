# orderedmappatch

Ordered-map incremental patching with atomic application and precisely
located failures.

## Patch format

A patch is a list of operations applied in order:

```json
{"op": "set",  "key": "k", "value": 1, "version": 3}
{"op": "del",  "key": "k", "version": 4}
{"op": "move", "key": "k", "index": 0}
```

Semantics:

- **Delete / reorder / multi-version interleaving** are all supported.
  Versions per key must strictly increase across the base map and the
  whole patch (tombstones included), so interleaved writes to the same
  key can never mix stale values or stale key order.
- `set` on a live key updates in place (position kept); on an absent or
  deleted key it re-inserts at the end. `del` leaves a tombstone version.
- **Atomicity**: every patch is fully validated against a delta shadow
  state before any mutation; a failed patch commits zero mutations.
- **Localization**: any failure raises `PatchError` with the exact
  `op_index`, `key`, and a machine-readable `reason`.

## Layout

- `orderedmappatch/ordered_map.py` — versioned ordered map
- `orderedmappatch/patch.py` — validation + atomic apply
- `orderedmappatch/reference.py` — naive oracle / throughput baseline
- `acceptance.py` — acceptance harness (writes `artifacts/acceptance.json`)
- `tests/` — unittest suite

## Run

```sh
python3 -m unittest discover -s tests
python3 acceptance.py
```

## Acceptance thresholds

- mapping consistency rate = 100% (240 scenarios vs oracle)
- partial application = 0 (200 failing patches, 0 committed mutations)
- error-location accuracy = 100% (200 injected faults)
- throughput retention >= 75% of the naive baseline
- temp space <= 10% of encoded input (in-place apply, no disk spill)
