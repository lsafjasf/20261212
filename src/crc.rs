use std::sync::OnceLock;

const POLY: u32 = 0xEDB8_8320;
const TABLE_BYTES: usize = 8 * 256 * 4;

struct Tables {
    t: [[u32; 256]; 8],
}

static TABLES: OnceLock<Tables> = OnceLock::new();

fn build_tables() -> Tables {
    let mut t = [[0u32; 256]; 8];
    for i in 0..256u32 {
        let mut c = i;
        for _ in 0..8 {
            c = (c >> 1) ^ (POLY & 0u32.wrapping_sub(c & 1));
        }
        t[0][i as usize] = c;
    }
    for i in 0..256 {
        for slice in 1..8 {
            let c = t[slice - 1][i];
            t[slice][i] = (c >> 8) ^ t[0][(c & 0xff) as usize];
        }
    }
    Tables { t }
}

#[inline]
fn tables() -> &'static Tables {
    TABLES.get_or_init(build_tables)
}

/// Standard IEEE CRC-32 (the polynomial used by zlib and the QVB1 format).
#[inline]
pub fn crc32(data: &[u8]) -> u32 {
    let t = &tables().t;
    let mut crc = 0xffff_ffffu32;
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        crc ^= u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        crc = t[7][(crc & 0xff) as usize]
            ^ t[6][((crc >> 8) & 0xff) as usize]
            ^ t[5][((crc >> 16) & 0xff) as usize]
            ^ t[4][(crc >> 24) as usize]
            ^ t[3][chunk[4] as usize]
            ^ t[2][chunk[5] as usize]
            ^ t[1][chunk[6] as usize]
            ^ t[0][chunk[7] as usize];
    }
    for &byte in remainder {
        crc = t[0][((crc ^ byte as u32) & 0xff) as usize] ^ (crc >> 8);
    }
    !crc
}

/// CRC-32 over a prefix, without materializing a temporary slice.
#[inline]
pub fn crc32_prefix(data: &[u8], end: usize) -> u32 {
    crc32(&data[..end.min(data.len())])
}

/// CRC-32 over a row record's tag, fixed fields and payload (excluding its
/// trailing checksum word).
#[inline]
pub fn row_checksum(data: &[u8], start: usize, payload_end: usize) -> u32 {
    crc32(&data[start..payload_end])
}

#[inline]
fn gf2_times(matrix: &[u32; 32], mut value: u32) -> u32 {
    let mut sum = 0u32;
    let mut index = 0;
    while value != 0 {
        if value & 1 != 0 {
            sum ^= matrix[index];
        }
        value >>= 1;
        index += 1;
    }
    sum
}

#[inline]
fn gf2_square(square: &mut [u32; 32], matrix: &[u32; 32]) {
    for index in 0..32 {
        square[index] = gf2_times(matrix, matrix[index]);
    }
}

/// Combine two CRC-32 values as if `crc2` covered `len2` bytes appended after
/// the bytes covered by `crc1`.
pub fn crc32_combine(crc1: u32, crc2: u32, len2: u64) -> u32 {
    if len2 == 0 {
        return crc1;
    }
    let mut odd = [0u32; 32];
    let mut even = [0u32; 32];
    odd[0] = POLY;
    let mut row = 1u32;
    for item in odd.iter_mut().skip(1) {
        *item = row;
        row <<= 1;
    }
    gf2_square(&mut even, &odd);
    gf2_square(&mut odd, &even);
    let mut crc1 = crc1;
    let mut len = len2;
    loop {
        gf2_square(&mut even, &odd);
        if len & 1 != 0 {
            crc1 = gf2_times(&even, crc1);
        }
        len >>= 1;
        if len == 0 {
            break;
        }
        gf2_square(&mut odd, &even);
        if len & 1 != 0 {
            crc1 = gf2_times(&odd, crc1);
        }
        len >>= 1;
        if len == 0 {
            break;
        }
    }
    crc1 ^ crc2
}

pub const TABLE_MEMORY_BYTES: usize = TABLE_BYTES;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vectors() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
        let fixture = include_bytes!("../artifacts/fixture.qvb");
        assert_eq!(row_checksum(fixture, 0x48, 0x68), 0xB031_A4DB);
        let left = crc32(b"123");
        let right = crc32(b"456789");
        assert_eq!(crc32_combine(left, right, 6), crc32(b"123456789"));
    }
}
