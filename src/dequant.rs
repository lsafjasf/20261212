use crate::format::{ROW_CRC_BYTES, ROW_HEADER_BYTES};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Precision {
    I8,
    I16,
    I4,
}

impl Precision {
    #[inline(always)]
    pub const fn from_code(code: u32) -> Option<Self> {
        match code {
            1 => Some(Self::I8),
            2 => Some(Self::I16),
            3 => Some(Self::I4),
            _ => None,
        }
    }

    #[inline(always)]
    pub const fn code(self) -> u32 {
        match self {
            Self::I8 => 1,
            Self::I16 => 2,
            Self::I4 => 3,
        }
    }

    #[inline(always)]
    pub const fn label(self) -> &'static str {
        match self {
            Self::I8 => "int8",
            Self::I16 => "int16",
            Self::I4 => "int4",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DequantError {
    InvalidPrecision(u32),
    TruncatedPayload { got: usize, need: usize },
    OutputTooSmall { got: usize, need: usize },
}

impl fmt::Display for DequantError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPrecision(code) => write!(f, "unsupported precision code {code}"),
            Self::TruncatedPayload { got, need } => {
                write!(f, "payload has {got} bytes, needs {need}")
            }
            Self::OutputTooSmall { got, need } => {
                write!(f, "output has {got} floats, needs {need}")
            }
        }
    }
}

impl std::error::Error for DequantError {}

#[inline(always)]
pub const fn payload_bytes(precision: Precision, elements: usize) -> usize {
    match precision {
        Precision::I8 => elements,
        Precision::I16 => elements.saturating_mul(2),
        Precision::I4 => elements.saturating_add(1) / 2,
    }
}

#[inline(always)]
pub const fn row_record_bytes(precision: Precision, elements: usize) -> usize {
    ROW_HEADER_BYTES + payload_bytes(precision, elements) + ROW_CRC_BYTES
}

pub fn dequantize_row(
    precision: Precision,
    scale: f32,
    payload: &[u8],
    elements: usize,
) -> Result<Vec<f32>, DequantError> {
    let mut out = Vec::new();
    out.try_reserve_exact(elements)
        .map_err(|_| DequantError::OutputTooSmall {
            got: 0,
            need: elements,
        })?;
    out.resize(elements, 0.0);
    dequantize_row_into(precision, scale, payload, elements, &mut out)?;
    Ok(out)
}

/// Decode exactly `elements` values. The first `(elements + 1) / 2` bytes of
/// the payload are used for packed int4, low nibble first; nibbles are
/// sign-extended from four bits.
pub fn dequantize_row_into(
    precision: Precision,
    scale: f32,
    payload: &[u8],
    elements: usize,
    out: &mut [f32],
) -> Result<(), DequantError> {
    let need = payload_bytes(precision, elements);
    if out.len() < elements {
        return Err(DequantError::OutputTooSmall {
            got: out.len(),
            need: elements,
        });
    }
    if payload.len() < need {
        return Err(DequantError::TruncatedPayload {
            got: payload.len(),
            need,
        });
    }
    match precision {
        Precision::I8 => decode_i8(scale, &payload[..need], &mut out[..elements]),
        Precision::I16 => decode_i16(scale, &payload[..need], &mut out[..elements]),
        Precision::I4 => decode_i4(scale, &payload[..need], &mut out[..elements]),
    }
    Ok(())
}

/// Generic reference path used by the benchmark baseline: one mode branch and
/// one conversion per element, with the same sink as the validated decoder.
#[inline(never)]
pub fn dequantize_baseline_into(
    precision: Precision,
    scale: f32,
    payload: &[u8],
    elements: usize,
    out: &mut [f32],
) -> Result<(), DequantError> {
    let need = payload_bytes(precision, elements);
    if payload.len() < need || out.len() < elements {
        return Err(DequantError::TruncatedPayload {
            got: payload.len(),
            need,
        });
    }
    for index in 0..elements {
        let value = match precision {
            Precision::I8 => payload[index] as i8 as i32,
            Precision::I16 => {
                let at = index * 2;
                i16::from_be_bytes([payload[at], payload[at + 1]]) as i32
            }
            Precision::I4 => {
                let byte = payload[index / 2];
                let nibble = if index & 1 == 0 {
                    byte & 0x0f
                } else {
                    byte >> 4
                };
                if nibble >= 8 {
                    nibble as i32 - 16
                } else {
                    nibble as i32
                }
            }
        };
        out[index] = value as f32 * scale;
    }
    Ok(())
}

#[inline(always)]
fn decode_i8(scale: f32, payload: &[u8], out: &mut [f32]) {
    for (dst, &raw) in out.iter_mut().zip(payload) {
        *dst = (raw as i8 as f32) * scale;
    }
}

#[inline(always)]
fn decode_i16(scale: f32, payload: &[u8], out: &mut [f32]) {
    let (words, _) = payload.as_chunks::<2>();
    for (dst, raw) in out.iter_mut().zip(words) {
        let value = i16::from_be_bytes([raw[0], raw[1]]) as f32;
        *dst = value * scale;
    }
}

#[inline(always)]
fn decode_i4(scale: f32, payload: &[u8], out: &mut [f32]) {
    let mut index = 0;
    for &byte in payload {
        let low = sign_extend_nibble(byte & 0x0f) as f32;
        out[index] = low * scale;
        index += 1;
        if index == out.len() {
            break;
        }
        let high = sign_extend_nibble(byte >> 4) as f32;
        out[index] = high * scale;
        index += 1;
    }
}

#[inline(always)]
const fn sign_extend_nibble(nibble: u8) -> i8 {
    if nibble >= 8 {
        (nibble as i8) - 16
    } else {
        nibble as i8
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_and_record_sizes() {
        assert_eq!(payload_bytes(Precision::I8, 17), 17);
        assert_eq!(payload_bytes(Precision::I16, 17), 34);
        assert_eq!(payload_bytes(Precision::I4, 17), 9);
        assert_eq!(row_record_bytes(Precision::I4, 17), 29);
        assert_eq!(row_record_bytes(Precision::I8, 16), 36);
    }

    #[test]
    fn nibble_order_and_sign() {
        let payload = [0x1a, 0xf8, 0x7f];
        let values = dequantize_row(Precision::I4, 0.5, &payload, 6).expect("valid packed row");
        assert_eq!(values, vec![-3.0, 0.5, -4.0, -0.5, -0.5, 3.5]);
    }

    #[test]
    fn signed_widening() {
        assert_eq!(
            dequantize_row(Precision::I8, 0.25, &[0xff, 0x7f, 0x80], 3).unwrap(),
            vec![-0.25, 31.75, -32.0]
        );
        assert_eq!(
            dequantize_row(Precision::I16, 1.0, &[0x00, 0xc8, 0xff, 0xff], 2).unwrap(),
            vec![200.0, -1.0]
        );
        assert_eq!(
            dequantize_row(Precision::I16, 1.0, &[0x80, 0x00], 1).unwrap(),
            vec![-32768.0]
        );
    }

    #[test]
    fn baseline_matches_validated() {
        let payload = [0x1a, 0xf8, 0xd6, 0xb4, 0x92, 0x70, 0x5e, 0x3c];
        let mut fast = [0.0; 16];
        let mut slow = [0.0; 16];
        dequantize_row_into(Precision::I4, 0.375, &payload, 16, &mut fast).unwrap();
        dequantize_baseline_into(Precision::I4, 0.375, &payload, 16, &mut slow).unwrap();
        assert_eq!(fast, slow);
    }
}
