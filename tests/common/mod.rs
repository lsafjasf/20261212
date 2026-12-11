#![allow(dead_code)]

pub fn guard32(bytes: &[u8]) -> u32 {
    let mut hash = 0x9e37_79b9u32;
    for chunk in bytes.as_chunks::<4>().0 {
        let word = u32::from_le_bytes(*chunk);
        hash ^= word.wrapping_add(0x85eb_ca6b);
        hash = hash.rotate_left(13).wrapping_mul(0xc2b2_ae35);
    }
    hash ^ (bytes.len() as u32).wrapping_mul(0x27d4_eb2f)
}

pub fn put_u32(data: &mut [u8], offset: usize, value: u32) {
    data[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

pub fn row_starts(data: &[u8]) -> Vec<usize> {
    let mut rows = Vec::new();
    let mut pos = 32;
    while pos + 32 <= data.len() {
        rows.push(pos);
        let row_len = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap()) as usize;
        pos += row_len;
    }
    rows
}

pub fn reseal_row(data: &mut [u8], start: usize) {
    let guard = guard32(&data[start..start + 28]);
    put_u32(data, start + 28, guard);
    let row_len = u32::from_le_bytes(data[start + 4..start + 8].try_into().unwrap());
    let sequence = u64::from_le_bytes(data[start + 16..start + 24].try_into().unwrap());
    let low = sequence as u32;
    let high = (sequence >> 32) as u32;
    let closure = row_len.rotate_left(7)
        ^ low.rotate_left(11)
        ^ high.rotate_left(19)
        ^ guard.rotate_left(3)
        ^ 0xa5a5_5a5a;
    put_u32(data, start + row_len as usize - 4, closure);
}

pub fn reseal_header(data: &mut [u8]) {
    let guard = guard32(&data[..28]);
    put_u32(data, 28, guard);
}

pub fn set_file_len(data: &mut [u8], len: u64) {
    data[16..24].copy_from_slice(&len.to_le_bytes());
    reseal_header(data);
}
