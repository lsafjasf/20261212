# FPD1 Fixed-Point Decimal Record Format

FPD1 stores a stream of fixed-point decimal records. Every value is an
exact triple of **sign**, **scale** (decimal exponent) and **mantissa**
(significand digits). All multi-byte integers are little-endian.

## Stream layout

| Offset | Size | Field |
|--------|------|-------|
| 0      | 4    | magic `"FPD1"` |
| 4      | 1    | version, must be `1` |
| 5      | 1    | flags: bit0 = CRC32C protected (1) / bare stream (0); bits 1-7 reserved, must be 0 |
| 6      | 2    | reserved, must be `0` |
| 8      | 4    | `count`: record count, `1..1048576` (u32) |
| 12     | 4    | header CRC32C over bytes 0..11 |
| 16     | N    | `count` records, each 16 bytes (see below) |
| 16+N   | 4    | stream CRC32C over the N record bytes, present only when bit0 of flags is 1 |

`N = count * 16`; a bare stream is `16 + N` bytes, a protected stream is
`20 + N` bytes.

## Record layout (16 bytes, little-endian)

| Offset | Size | Field |
|--------|------|-------|
| 0      | 1    | `flags`: bit0 = sign (1 = negative), bits 1-7 reserved, must be 0 |
| 1      | 1    | `scale_raw`: power of ten, biased encoding `scale = scale_raw - 4`, range `0..8` |
| 2      | 2    | reserved, must be `0` |
| 4      | 4    | `hi`: high 32 bits of the unsigned mantissa |
| 8      | 8    | `lo`: low 64 bits of the unsigned mantissa |

The mantissa is the 96-bit unsigned value `(uint64)hi << 64 | lo`.

## Joint boundary validation

Sign, scale and mantissa are validated **together** before any record is
emitted. A record is legal only when every condition below holds:

1. All reserved bits/bytes (record flags bits 1-7, record bytes 2-3)
   are zero.
2. `scale_raw` is in `4..12`, i.e. the decimal scale is in `0..8`.
3. The mantissa is in `1..10^18 - 1`. Mantissa `0` is illegal: zero is
   not a valid record (and has no canonical sign).
4. The mantissa has no non-significant leading zeros: its decimal digit
   count must be at most `18 - scale`, i.e.
   `mantissa < 10^(18 - scale)`. This is the joint sign/scale/mantissa
   boundary: a value legal at one scale is rejected at a coarser scale
   instead of being silently re-interpreted or truncated.

## Canonical decimal text

- Encoding accepts an optional `+`/`-` sign, one integer digit group and
  optionally one `.` followed by fractional digits; underscores and
  leading/trailing whitespace are rejected.
- The canonical form normalizes every value to the finest representable
  scale: trailing fractional zeros are stripped while
  `scale <= 8` and the mantissa stays below `10^18`.
- Inputs requiring more than 8 fractional digits, more than 18
  significant digits, or a mantissa of zero are rejected; nothing is
  rounded.
- Legal encodings round-trip bit-for-bit through encode/decode and
  digit-for-digit through text.

## Error classification

| Code | Meaning |
|------|---------|
| `FPD_OK` | success |
| `FPD_ERR_INVALID` | malformed text or a field outside its legal range |
| `FPD_ERR_TRUNCATED` | buffer ends before the declared records are consumed |
| `FPD_ERR_MISALIGNED` | bad magic/version/flags, or trailing bytes after the stream |
| `FPD_ERR_CORRUPT` | header or stream CRC32C mismatch |

## Failure isolation

Decoding is two-phase: the whole stream (header, every joint record
boundary, length and CRC) is validated before a single output record is
written. On any error the caller's output buffer is left untouched, so a
record that overflows precision, an over-long fraction, or a precision
fallback can never corrupt or shift a later field.

## Limits and memory

- At most `1048576` records of 16 bytes: a stream is at most ~16 MiB and
  a decoded record array is ~16 MiB, keeping peak memory well under the
  96 MB budget.
- The decoder allocates no memory itself; it writes only into the
  caller-provided output array.
