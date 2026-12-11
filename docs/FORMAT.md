# MXT1 wire format

All integers are little-endian. A table is one 32-byte header followed by
variable-length message rows. `channel_limit` is an upper bound, not a count.

## Header (32 bytes)

| Offset | Width | Field | Rule |
| ---: | ---: | --- | --- |
| 0 | 4 | magic | `MXT1` |
| 4 | 1 | version | `1` |
| 5 | 1 | header_len | `32` |
| 6 | 1 | flags | `0` |
| 7 | 1 | reserved | `0` |
| 8 | 4 | row_count | declared number of accepted rows |
| 12 | 2 | channel_limit | `1..=65535` |
| 14 | 2 | reserved | `0` |
| 16 | 8 | file_len | total bytes |
| 24 | 4 | reserved | `0` |
| 28 | 4 | header_guard | `guard32(bytes[0..28])` |

`file_len` mismatch is isolated as a body error; the decoder parses the
available prefix instead of rejecting the whole table.

## Message row

| Offset | Width | Field | Rule |
| ---: | ---: | --- | --- |
| 0 | 4 | marker | `MXR1` |
| 4 | 4 | row_len | `32 + payload_len + 8` |
| 8 | 2 | channel_id | `1..=channel_limit` |
| 10 | 1 | priority | `0..=7` |
| 11 | 1 | state | `0` open, `1` terminated |
| 12 | 1 | control | `0` |
| 13 | 3 | reserved | all zero |
| 16 | 8 | sequence | strictly increasing |
| 24 | 4 | payload_len | payload byte count |
| 28 | 4 | header_guard | `guard32(bytes[0..28])` |
| 32 | payload_len | payload | opaque bytes |
| `row_len - 8` | 4 | trailer | `MEND` |
| `row_len - 4` | 4 | closure | binds length, sequence and header guard |

The closure is:

```text
closure = rotl32(row_len, 7)
        ^ rotl32(sequence_low32, 11)
        ^ rotl32(sequence_high32, 19)
        ^ rotl32(header_guard, 3)
        ^ 0xa5a55a5a
```

`guard32` is a non-cryptographic 32-bit mixing guard:

```text
h = 0x9e3779b9
for each little-endian u32 word w:
    h ^= w + 0x85ebca6b
    h  = rotl32(h, 13) * 0xc2b2ae35
guard32 = h ^ (byte_len * 0x27d4eb2f)
```

The header guard detects field corruption. The trailer closure makes an
altered `row_len` safe: a length that reaches into the next message no longer
matches the closure produced for that row. These values protect against
corruption, not adversarial forgery.

## Channel admission

Rows are processed in wire order. `channel_id` is the only routing key:

- first appearance creates a `Channel` in first-appearance order;
- every later row with the same id appends to that same channel;
- a different id, even at an adjacent offset, never inherits the prior channel;
- an `Open` row may be followed by more rows for that channel;
- a `Terminated` row is accepted, then all later rows with that id are rejected.

The accepted message sequence must be strictly increasing. Gaps are allowed:
rejected rows do not advance the last accepted sequence, so a healthy row after
one or more bad rows remains recoverable.

## Isolation and resynchronization

For every candidate row the decoder checks, in order:

1. marker, minimum length, and in-buffer row boundary;
2. header guard;
3. `row_len == 32 + payload_len + 8`;
4. trailer marker and closure;
5. channel id, priority, state, flags/reserved bytes, sequence and terminal state.

If length or boundary fields are untrustworthy, the decoder searches for the
next `MXR1` marker and resumes there. If a row is structurally bounded but fails
semantic admission, the decoder skips exactly that row and continues at
`row_start + row_len`; this avoids interpreting a fake marker inside its payload.

No rejected row contributes metadata or payload to the result. Errors report the
row start, the failing field offset, and the available sequence when known.

## Bounds

Payloads borrow the caller's input slice; the decoder does not copy them.
`DecodeOptions` defaults:

- `max_messages = 1,500,000`
- `max_errors = 65,536`

Additional errors are counted in `Stats::suppressed_errors`. Channel maps are
bounded by the 16-bit `channel_limit`. A caller that owns a large input buffer
must include that buffer in its own process memory budget.
