pub(crate) const PAGE_SIZE: usize = 4096;
pub(crate) const HEADER_REGION_BYTES: usize = 64 * 1024;
pub(crate) const BANK_HEADER_BYTES: usize = PAGE_SIZE;

pub(crate) const STORE_MAGIC: u64 = 0x4d4d_4150_5345_5256;
pub(crate) const STORE_VERSION: u32 = 1;
pub(crate) const BANK_MAGIC: u64 = 0x4d4d_4241_4e4b_0001;

#[repr(C)]
pub(crate) struct StoreHeader {
    pub magic: u64,
    pub version: u32,
    pub bank_count: u32,
    pub bank_size: u64,
    pub published_generation: u64,
    pub reserved: [u64; 3],
}

#[repr(C)]
pub(crate) struct BankHeader {
    pub magic: u64,
    pub generation: u64,
    pub payload_len: u64,
    pub checksum: u64,
    pub data_offset: u64,
    pub reserved: [u64; 3],
}

pub(crate) const fn checked_bank_count(count: usize) -> bool {
    count >= 2 && count <= 64
}

pub(crate) fn store_len(bank_count: usize, bank_size: usize) -> Option<usize> {
    bank_count
        .checked_mul(bank_size)
        .and_then(|banks| HEADER_REGION_BYTES.checked_add(banks))
}

pub(crate) const fn max_payload(bank_size: usize) -> usize {
    bank_size.saturating_sub(BANK_HEADER_BYTES)
}

pub(crate) const fn bank_offset(bank: usize, bank_size: usize) -> usize {
    HEADER_REGION_BYTES + bank * bank_size
}

pub(crate) const fn pages_for_touched_bank(payload_len: usize) -> usize {
    let touched = BANK_HEADER_BYTES.saturating_add(payload_len);
    touched.div_ceil(PAGE_SIZE)
}
