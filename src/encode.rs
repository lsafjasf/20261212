use crate::crc::crc32;
use crate::dequant::{payload_bytes, Precision};
use crate::format::{
    FOOTER_BYTES, GROUP_BOUNDARY_BYTES, GROUP_HEADER_BYTES, HEADER_SIZE, MAGIC, ROW_HEADER_BYTES,
    SCALE_HEADER_BYTES, VERSION,
};

/// Build a deterministic, checksum-complete QVB1 block. Group precision codes
/// cycle through int8, int16, int4 so the benchmark exercises every boundary.
pub fn encode_synthetic(
    groups: u32,
    rows_per_group: u32,
    dimension: u32,
    mixed_precision: u32,
    seed: u64,
) -> Vec<u8> {
    let modes = [Precision::I8, Precision::I16, Precision::I4];
    let scales = [0.125f32, 1.0, 0.375, 0.25, 0.5, 0.125, 1.0, 0.375];
    let total_rows = groups as u64 * rows_per_group as u64;
    let mut capacity = HEADER_SIZE + FOOTER_BYTES;
    for group in 0..groups {
        let precision = modes[group as usize % modes.len()];
        capacity += GROUP_HEADER_BYTES
            + SCALE_HEADER_BYTES
            + GROUP_BOUNDARY_BYTES
            + rows_per_group as usize * (ROW_HEADER_BYTES + 4)
            + rows_per_group as usize * payload_bytes(precision, dimension as usize);
    }
    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(MAGIC);
    push_u32(&mut out, VERSION);
    push_u32(&mut out, HEADER_SIZE as u32);
    push_u32(&mut out, groups);
    push_u32(&mut out, total_rows.min(u32::MAX as u64) as u32);
    push_u32(&mut out, dimension);
    push_u32(&mut out, mixed_precision);
    push_u32(&mut out, 0);

    for group in 0..groups {
        let precision = modes[group as usize % modes.len()];
        let scale = scales[group as usize % scales.len()];
        out.extend_from_slice(b"QGRP");
        push_u32(&mut out, group);
        push_u32(&mut out, precision.code());
        push_u32(&mut out, rows_per_group);
        push_u32(&mut out, dimension);
        out.extend_from_slice(b"SCAL");
        push_f32(&mut out, scale);
        push_u64(&mut out, 0);
        push_u32(&mut out, 0);
        let scale_span_at = out.len() - 12;
        let rows_start = out.len();
        for row in 0..rows_per_group {
            encode_row(&mut out, precision, row, dimension, seed);
        }
        let span = (out.len() - rows_start) as u64;
        write_u64_at(&mut out, scale_span_at, span);
        out.extend_from_slice(b"QGBN");
        push_u32(&mut out, group);
        push_u32(&mut out, rows_per_group);
        push_u32(&mut out, span as u32);
    }

    let footer_start = out.len();
    out.extend_from_slice(b"QEND");
    push_u32(&mut out, total_rows.min(u32::MAX as u64) as u32);
    push_u32(&mut out, groups);
    push_u32(&mut out, (footer_start - HEADER_SIZE) as u32);
    let crc = crc32(&out);
    push_u32(&mut out, crc);
    out
}

fn encode_row(out: &mut Vec<u8>, precision: Precision, row: u32, dimension: u32, seed: u64) {
    let row_start = out.len();
    out.extend_from_slice(b"QROW");
    push_u32(out, row);
    push_u32(out, dimension);
    push_u32(out, precision.code());
    let mut column = 0u32;
    match precision {
        Precision::I8 => {
            for _ in 0..dimension {
                let value = synthetic_value(row, column, seed, 0xff) as i8;
                out.push(value as u8);
                column += 1;
            }
        }
        Precision::I16 => {
            for _ in 0..dimension {
                let value = synthetic_value(row, column, seed, 0xffff) as i16;
                out.extend_from_slice(&value.to_be_bytes());
                column += 1;
            }
        }
        Precision::I4 => {
            let bytes = payload_bytes(precision, dimension as usize);
            for _ in 0..bytes {
                let low = (synthetic_value(row, column, seed, 0x0f) as i32 - 8) as u8 & 0x0f;
                column += 1;
                let high = if column < dimension {
                    let value = (synthetic_value(row, column, seed, 0x0f) as i32 - 8) as u8 & 0x0f;
                    column += 1;
                    value
                } else {
                    0
                };
                out.push(low | (high << 4));
            }
        }
    }
    let crc = crc32(&out[row_start..]);
    push_u32(out, crc);
}

#[inline(always)]
fn synthetic_value(row: u32, column: u32, seed: u64, mask: u32) -> u32 {
    let mut value = (row as u64)
        .wrapping_mul(0x9E37_79B1)
        .wrapping_add((column as u64).wrapping_mul(0x85EB_CA77))
        .wrapping_add(seed);
    value ^= value >> 17;
    value = value.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value ^= value >> 29;
    value as u32 & mask
}

#[inline(always)]
fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

#[inline(always)]
fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

#[inline(always)]
fn push_f32(out: &mut Vec<u8>, value: f32) {
    out.extend_from_slice(&value.to_le_bytes());
}

#[inline(always)]
fn write_u64_at(out: &mut [u8], offset: usize, value: u64) {
    out[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::validate::validate_bytes;

    #[test]
    fn synthetic_block_is_valid() {
        let data = encode_synthetic(4, 3, 17, 1, 7);
        let report = validate_bytes(&data, &mut |_| {});
        assert!(report.issues.is_empty(), "{:?}", report.issues);
        assert_eq!(report.rows_seen, 12);
        assert_eq!(report.rows_recovered, 12);
        assert!(report.complete);
    }
}
