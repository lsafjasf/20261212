# RDC1 Run-Length / Delta Combined Format

RDC1 combines run-length, constant-step and variable-delta coding in one
block. Every multi-byte integer is little-endian. The three structural
event classes use disjoint tags and independent budgets, so an extra-long
run, a negative step and a bucket crossing can never consume or mask one
another.

## Header (28 bytes)

| Offset | Size | Field |
|--------|------|-------|
| 0      | 4    | magic `RDC1` |
| 4      | 1    | version, must be `1` |
| 5..7   | 3    | reserved, must be `0` |
| 8      | 4    | `count`: total int64 elements, `1..2^27` |
| 12     | 4    | reserved, must be `0` |
| 16     | 4    | `payload_len`: payload length in bytes |
| 20     | 4    | seeded CRC32C of the payload (seed `0xDEADBEEF`) |
| 24     | 4    | CRC32C of header bytes `0..23` |

## Payload

The payload starts with an 8-byte signed anchor (the first element). The
remaining elements are described by tagged records.

| Tag    | Class / independent budget | Body |
|--------|----------------------------|------|
| `0x10` | RUN (long-run budget)      | value `i64`, count ULEB128 `<= 1,000,000` |
| `0x2w` | STEP (negative-step budget), `w` in `1,2,4,8` | delta `i(w)`, count ULEB128 |
| `0x4w` | DELTAS (bucket budget), `w` in `1,2,4,8` | count ULEB128, then `count` signed deltas of width `w` |

ULEB128 counts are canonical, non-zero and at most 5 bytes. A STEP
delta must use its minimal (canonical) signed width. A DELTAS block has
one fixed width for its whole inner loop; the encoder opens a new block
when a delta needs a wider bucket or the block reaches 65536 elements.
Each new block whose width differs from the previous one is charged once
to the bucket-crossing counter.

## Trailer (8 bytes)

Two CRC32C values over the payload: the standard one (seed 0) followed
by the seeded one (seed `0xDEADBEEF`, mirrored in header offset 20). The
pair is computed in a single pass and gives an effective ~64-bit
integrity credential, which backs the 100% illegal-combination rejection
rate without a second full scan.

## Joint validation, before any element is emitted

1. Magic and header CRC must match, else `RLDC_ERR_MISALIGNED`.
2. Version, reserved bytes and `count` are range-checked, else
   `RLDC_ERR_INVALID`.
3. `28 + payload_len + 8` must equal the buffer length exactly, else
   `RLDC_ERR_MISALIGNED` (a mutated length cannot skip the checksum).
4. Both payload CRCs and the mirrored seeded CRC must match, else
   `RLDC_ERR_CORRUPT`.
5. Every tag, varint, canonical STEP width, per-budget count limit and
   running element total is validated while parsing; any contradiction
   returns `RLDC_ERR_INVALID` / `RLDC_ERR_TRUNCATED`.
6. The records must reconstruct exactly `count` elements with no
   trailing bytes, otherwise `RLDC_ERR_MISALIGNED`.

The decoder writes only into the caller-provided output buffer and
allocates no memory itself. No element is emitted until every check
above has passed, so an illegal block never produces a partial result.

## Independent budgets (`rldc_stats`)

- `run_records`, `run_splits`: long-run usage and `RLDC_RUN_MAX` splits.
- `step_records`, `step_negative`, `step_splits`: signed steps, the
  negative subset, and their own `RLDC_RUN_MAX` splits (never charged to
  the run budget).
- `delta_blocks`, `bucket_crossings`, `delta_elements`: bucket usage and
  every width change, independent of the run and step counters.

Each event increments exactly one class of counters, which is what keeps
the three failure modes from masking each other.
