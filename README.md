# RDC1 - Run-Length / Delta Combined Codec

A dependency-free C99 codec that combines run-length, signed constant-
step and bucketed variable-delta coding with three independent budgets.
See `docs/FORMAT.md` for the wire format and validation rules.

## Guarantees

- Legal sequences restore element-for-element: 100% round-trip across
  long runs, negative steps, bucket crossings, mixed data and edge
  values (`INT64_MIN`/`INT64_MAX`), plus randomized fuzzing.
- Illegal combinations are rejected at 100%: bad magic/version, header or
  payload CRC mismatch, length/trailing-byte contradictions, reserved
  tags, non-canonical varints and step widths, zero/over-budget counts,
  and 5000 forced byte-mutation trials per run. No element is emitted
  until every check passes.
- Independent budgets: long-run continuations, signed (negative) steps
  and delta-bucket crossings use disjoint tags and separate counters in
  `rldc_stats`, so the three event classes cannot mask one another.
- Peak memory stays under 192 MiB; the decoder allocates nothing and
  writes only into the caller-provided output buffer.
- Validating decode throughput stays above 65% of a validation-free
  in-memory int64 traversal using the same sink.

## Build, test, benchmark

```sh
make test   # round-trip, independent-budget and rejection suite
make bench  # throughput floor (0.65) and 192 MiB memory budget
```

The benchmark writes its machine-readable report to
`artifacts/rldc-benchmark.json`. Timings use the median of 25 samples to
stay robust to scheduler and cache jitter.

## Layout

- `src/rldc.h`, `src/rldc.c` - encoder/decoder, C99, no dependencies.
  CRC32C uses SSE4.2 when available with a portable software fallback.
- `tests/test_rldc.c` - requirement and fuzz tests.
- `bench/bench_rldc.c` - workload throughput and memory benchmark.
- `docs/FORMAT.md` - block format, budgets and joint validation rules.
