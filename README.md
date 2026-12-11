# FPD1 - Fixed-Point Decimal Record Codec

Binary fixed-point decimal record codec with **joint validation of sign,
scale and mantissa**. Every value is an exact `(sign, scale, mantissa)`
triple; nothing is ever rounded or precision-fallen-back. See
`docs/FORMAT.md` for the wire format and the boundary rules.

## Guarantees

- Legal values round-trip bit-for-bit through the binary stream and
  digit-for-digit through canonical decimal text (100% restore).
- Illegal encodings are rejected 100%: reserved bits/bytes, scale out of
  `0..8`, zero/overflow mantissas and the joint sign/scale/mantissa
  digit-count boundary are all checked before any output is emitted.
- Over-long fractions (`> 8` digits) and over-precision values
  (`>= 10^18`) are refused, never truncated. On any error the written
  output region is left untouched or zeroed, so a bad record cannot
  corrupt or shift a later field.
- Peak memory stays under 96 MB: the largest legal stream is ~16 MiB,
  the decoded array ~16 MiB, and the decoder allocates nothing itself.
- Validation costs under 10% of throughput versus an equal-work
  unpack+CRC baseline (fused single-pass decode; SSE4.2 CRC32C with a
  portable slicing-by-8 fallback).

## Build, test, benchmark

```sh
make test       # correctness suite: round-trip, boundaries, fuzz, CRC
make test-soft  # same suite forced onto the portable software CRC path
make bench      # throughput (equal-work base) and the 96 MB memory check
```

## Layout

- `src/fpd.h`, `src/fpd.c` - parser/formatter, record and stream codec
- `tests/test_fpd.c` - requirement and fuzz tests (~290k checks)
- `bench/bench_fpd.c` - throughput and peak-RSS budget benchmark
- `docs/FORMAT.md` - stream/record layout and joint validation rules

## Portability

C99, no external dependencies. On x86/x86-64 the codec uses the SSE4.2
`CRC32` instruction when the CPU reports it (runtime `cpuid` probe) and
otherwise uses the slicing-by-8 software table. Compiling with
`-DFPD_NO_HW_CRC` removes the hardware path entirely, which is also used
by `make test-soft` to verify the portable implementation.
