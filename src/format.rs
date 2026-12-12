use std::fmt;

pub const MAGIC: &[u8; 4] = b"QVB1";
pub const VERSION: u32 = 1;
pub const HEADER_SIZE: usize = 32;

pub const QGRP: &[u8; 4] = b"QGRP";
pub const SCAL: &[u8; 4] = b"SCAL";
pub const QROW: &[u8; 4] = b"QROW";
pub const QGBN: &[u8; 4] = b"QGBN";
pub const QEND: &[u8; 4] = b"QEND";

pub const GROUP_HEADER_BYTES: usize = 20;
pub const SCALE_HEADER_BYTES: usize = 20;
pub const ROW_HEADER_BYTES: usize = 16;
pub const ROW_CRC_BYTES: usize = 4;
pub const GROUP_BOUNDARY_BYTES: usize = 16;
pub const FOOTER_BYTES: usize = 20;

pub const GROUP_ID_OFFSET: usize = 4;
pub const GROUP_PRECISION_OFFSET: usize = 8;
pub const GROUP_ROWS_OFFSET: usize = 12;
pub const GROUP_ELEMENTS_OFFSET: usize = 16;

pub const SCALE_VALUE_OFFSET: usize = 4;
pub const SCALE_SPAN_OFFSET: usize = 8;
pub const SCALE_RESERVED_OFFSET: usize = 16;

pub const ROW_ID_OFFSET: usize = 4;
pub const ROW_ELEMENTS_OFFSET: usize = 8;
pub const ROW_PRECISION_OFFSET: usize = 12;

pub const BOUNDARY_GROUP_OFFSET: usize = 4;
pub const BOUNDARY_ROWS_OFFSET: usize = 8;
pub const BOUNDARY_SPAN_OFFSET: usize = 12;

pub const FOOTER_ROWS_OFFSET: usize = 4;
pub const FOOTER_GROUPS_OFFSET: usize = 8;
pub const FOOTER_PAYLOAD_OFFSET: usize = 12;
pub const FOOTER_CRC_OFFSET: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub groups: u32,
    pub total_rows: u32,
    pub dimension: u32,
    pub mixed_precision: u32,
    pub reserved: u32,
    pub header_size: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatError {
    TooShort { got: usize, need: usize },
    BadMagic([u8; 4]),
    BadVersion(u32),
    BadHeaderSize(u32),
    ZeroGroups,
    ZeroDimension,
}

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooShort { got, need } => {
                write!(f, "input has {got} bytes, header needs {need}")
            }
            Self::BadMagic(got) => write!(f, "bad magic {got:?}, expected QVB1"),
            Self::BadVersion(v) => write!(f, "unsupported QVB version {v}"),
            Self::BadHeaderSize(v) => write!(f, "unsupported header size {v}"),
            Self::ZeroGroups => write!(f, "header declares zero groups"),
            Self::ZeroDimension => write!(f, "header declares zero elements per row"),
        }
    }
}

impl std::error::Error for FormatError {}

pub fn parse_header(data: &[u8]) -> Result<Header, FormatError> {
    if data.len() < HEADER_SIZE {
        return Err(FormatError::TooShort {
            got: data.len(),
            need: HEADER_SIZE,
        });
    }
    let mut magic = [0u8; 4];
    magic.copy_from_slice(&data[0..4]);
    if &magic != MAGIC {
        return Err(FormatError::BadMagic(magic));
    }
    let version = u32_at(data, 4);
    if version != VERSION {
        return Err(FormatError::BadVersion(version));
    }
    let header_size = u32_at(data, 8);
    if header_size as usize != HEADER_SIZE {
        return Err(FormatError::BadHeaderSize(header_size));
    }
    let header = Header {
        groups: u32_at(data, 12),
        total_rows: u32_at(data, 16),
        dimension: u32_at(data, 20),
        mixed_precision: u32_at(data, 24),
        reserved: u32_at(data, 28),
        header_size,
    };
    if header.groups == 0 {
        return Err(FormatError::ZeroGroups);
    }
    if header.dimension == 0 {
        return Err(FormatError::ZeroDimension);
    }
    Ok(header)
}

#[inline(always)]
pub fn u32_at(data: &[u8], offset: usize) -> u32 {
    debug_assert!(offset + 4 <= data.len());
    u32::from_le_bytes([
        data[offset],
        data[offset + 1],
        data[offset + 2],
        data[offset + 3],
    ])
}

#[inline(always)]
pub fn i32_at(data: &[u8], offset: usize) -> i32 {
    u32_at(data, offset) as i32
}

#[inline(always)]
pub fn u64_at(data: &[u8], offset: usize) -> u64 {
    debug_assert!(offset + 8 <= data.len());
    u64::from_le_bytes([
        data[offset],
        data[offset + 1],
        data[offset + 2],
        data[offset + 3],
        data[offset + 4],
        data[offset + 5],
        data[offset + 6],
        data[offset + 7],
    ])
}

#[inline(always)]
pub fn f32_at(data: &[u8], offset: usize) -> f32 {
    f32::from_bits(u32_at(data, offset))
}

#[inline(always)]
pub fn tag_at(data: &[u8], offset: usize) -> Option<[u8; 4]> {
    if offset + 4 > data.len() {
        return None;
    }
    Some([
        data[offset],
        data[offset + 1],
        data[offset + 2],
        data[offset + 3],
    ])
}

#[inline(always)]
pub fn tag_eq(data: &[u8], offset: usize, tag: &[u8; 4]) -> bool {
    tag_at(data, offset).is_some_and(|t| &t == tag)
}
