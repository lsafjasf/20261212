# PLB1 Binary Polyline Block Format

PLB1 stores one polyline per block. All integers are little-endian.

## Layout

| Offset | Size | Field |
|--------|------|-------|
| 0      | 4    | magic `"PLB1"` |
| 4      | 1    | version, must be `1` |
| 5      | 1    | flags: bit0 = closed ring (1) / open polyline (0); bits 1-7 reserved, must be 0 |
| 6      | 1    | `dim`: components per point, `2` or `3` |
| 7      | 1    | `width`: bytes per component, one of `1, 2, 4, 8` |
| 8      | 4    | `count`: point count, `1..1048576` (u32) |
| 12     | 4    | header CRC32C over bytes 0..11 |
| 16     | N    | payload: `count*dim` signed components, `width` bytes each, two's complement |
| 16+N   | 4    | payload CRC32C over the N payload bytes |

`N = count * dim * width`; total block size is `20 + N` bytes.
CRC32C is the reflected Castagnoli CRC (polynomial `0x82F63B78`,
init/final xor `0xFFFFFFFF`), identical to the SSE4.2 `CRC32` instruction.

## Joint validation

The decoder validates `count`, `width` and the open/closed flag together
before emitting anything:

1. Magic must match, otherwise the block boundary was lost
   (`PLB_ERR_MISALIGNED`).
2. The header CRC32C must match, proving the header bytes are intact
   (`PLB_ERR_MISALIGNED` on failure).
3. Every field is range-checked: version, reserved flag bits, `dim`,
   `width`, `count` (`PLB_ERR_INVALID` on failure).
4. `count * dim * width` must equal the payload length exactly:
   a short buffer is `PLB_ERR_TRUNCATED`, trailing bytes are
   `PLB_ERR_MISALIGNED`.
5. The payload CRC32C must match (`PLB_ERR_CORRUPT` on failure).

Only after all checks pass are points emitted. On any error the result
contains no bad segment: pre-decode failures leave the output buffer
untouched; a payload CRC failure zeroes the written region.

## Limits

- `count <= 1048576` keeps the worst-case encoded block at 24 MiB + 20 B
  and the decoded point buffer at 24 MiB (dim 3, width 8), so a decode
  stays far below the 128 MB memory budget.
- The decoder itself allocates no memory; it writes only into the
  caller-provided output buffer.
