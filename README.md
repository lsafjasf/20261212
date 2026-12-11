# PLB1 - Binary Polyline Block Codec

Binary polyline block decoder with joint validation of coordinate count,
component width and the open/closed flag. See `docs/FORMAT.md` for the
wire format.

## Guarantees

- Legal polylines decode point-for-point (100% restore, all widths/dims).
- Truncated vs. misaligned inputs are classified with 100% accuracy
  (`PLB_ERR_TRUNCATED` / `PLB_ERR_MISALIGNED`).
- No bad segment ever enters the result: errors leave the output buffer
  untouched, or zero the written region on payload corruption.
- Validating decode throughput is within 10% of a raw unpack (fused
  single-pass decode + CRC32C, SSE4.2-accelerated with portable fallback).
- Peak memory stays under 128 MB (decoder allocates nothing itself).

## Build, test, benchmark

```sh
make test   # correctness suite (round-trip, classification, fuzz)
make bench  # throughput + memory budget check
```

## Layout

- `src/plb.h`, `src/plb.c` - encoder/decoder (C99, no dependencies)
- `tests/test_plb.c` - requirement tests
- `bench/bench_plb.c` - throughput/memory budget benchmark
- `docs/FORMAT.md` - block format and validation rules
