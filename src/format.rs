use std::fmt;

pub const MAGIC: &[u8; 4] = b"MXT1";
pub const ROW_MARKER: &[u8; 4] = b"MXR1";
pub const ROW_TRAILER: &[u8; 4] = b"MEND";
pub const VERSION: u8 = 1;
pub const HEADER_LEN: usize = 32;
pub const ROW_HEADER_LEN: usize = 32;
pub const ROW_TRAILER_LEN: usize = 8;
pub const MAX_PRIORITY: u8 = 7;
pub const CHANNEL_STATE_OPEN: u8 = 0;
pub const CHANNEL_STATE_TERMINATED: u8 = 1;
pub const DEFAULT_MAX_MESSAGES: usize = 1_500_000;

const HEADER_GUARD_OFFSET: usize = 28;
const ROW_GUARD_OFFSET: usize = 28;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ChannelState {
    Open = CHANNEL_STATE_OPEN,
    Terminated = CHANNEL_STATE_TERMINATED,
}

impl ChannelState {
    #[inline(always)]
    pub fn from_raw(value: u8) -> Option<Self> {
        match value {
            CHANNEL_STATE_OPEN => Some(Self::Open),
            CHANNEL_STATE_TERMINATED => Some(Self::Terminated),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Row<'a> {
    pub channel_id: u16,
    pub priority: u8,
    pub state: ChannelState,
    pub payload: &'a [u8],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodeError {
    pub row_index: usize,
    pub message: String,
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "row {}: {}", self.row_index, self.message)
    }
}

impl std::error::Error for EncodeError {}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Header {
    pub row_count: u32,
    pub channel_limit: u16,
    pub file_len: u64,
}

#[inline(always)]
pub(crate) fn guard32(bytes: &[u8]) -> u32 {
    debug_assert_eq!(bytes.len() % 4, 0);
    let mut hash = 0x9e37_79b9u32;
    for chunk in bytes.as_chunks::<4>().0 {
        let word = u32::from_le_bytes(*chunk);
        hash ^= word.wrapping_add(0x85eb_ca6b);
        hash = hash.rotate_left(13).wrapping_mul(0xc2b2_ae35);
    }
    hash ^ (bytes.len() as u32).wrapping_mul(0x27d4_eb2f)
}

#[inline(always)]
pub(crate) fn u16_at(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(bytes[offset..offset + 2].try_into().unwrap())
}

#[inline(always)]
pub(crate) fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

#[inline(always)]
pub(crate) fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

pub(crate) fn encode_header(header: Header) -> [u8; HEADER_LEN] {
    let mut out = [0u8; HEADER_LEN];
    out[0..4].copy_from_slice(MAGIC);
    out[4] = VERSION;
    out[5] = HEADER_LEN as u8;
    out[8..12].copy_from_slice(&header.row_count.to_le_bytes());
    out[12..14].copy_from_slice(&header.channel_limit.to_le_bytes());
    out[16..24].copy_from_slice(&header.file_len.to_le_bytes());
    let guard = guard32(&out[..HEADER_GUARD_OFFSET]);
    out[HEADER_GUARD_OFFSET..].copy_from_slice(&guard.to_le_bytes());
    out
}

pub(crate) fn decode_header(raw: &[u8; HEADER_LEN]) -> Result<Header, &'static str> {
    if &raw[0..4] != MAGIC {
        return Err("bad magic");
    }
    if raw[4] != VERSION {
        return Err("unsupported version");
    }
    if raw[5] as usize != HEADER_LEN {
        return Err("bad header length");
    }
    if raw[6] != 0 || raw[7] != 0 {
        return Err("bad header flags");
    }
    if raw[14] != 0 || raw[15] != 0 {
        return Err("bad header reserved field");
    }
    let actual_guard = u32_at(raw, HEADER_GUARD_OFFSET);
    let expected_guard = guard32(&raw[..HEADER_GUARD_OFFSET]);
    if actual_guard != expected_guard {
        return Err("bad header guard");
    }
    if u32_at(raw, 24) != 0 {
        return Err("bad header reserved field");
    }
    let channel_limit = u16_at(raw, 12);
    if channel_limit == 0 {
        return Err("channel limit is zero");
    }
    Ok(Header {
        row_count: u32_at(raw, 8),
        channel_limit,
        file_len: u64_at(raw, 16),
    })
}

pub(crate) fn encode_row_header(
    row_len: u32,
    channel_id: u16,
    priority: u8,
    state: u8,
    sequence: u64,
    payload_len: u32,
) -> [u8; ROW_HEADER_LEN] {
    let mut out = [0u8; ROW_HEADER_LEN];
    out[0..4].copy_from_slice(ROW_MARKER);
    out[4..8].copy_from_slice(&row_len.to_le_bytes());
    out[8..10].copy_from_slice(&channel_id.to_le_bytes());
    out[10] = priority;
    out[11] = state;
    out[16..24].copy_from_slice(&sequence.to_le_bytes());
    out[24..28].copy_from_slice(&payload_len.to_le_bytes());
    let guard = guard32(&out[..ROW_GUARD_OFFSET]);
    out[ROW_GUARD_OFFSET..].copy_from_slice(&guard.to_le_bytes());
    out
}

#[inline(always)]
pub(crate) fn closure_code(row_len: u32, sequence: u64, header_guard: u32) -> u32 {
    let low = sequence as u32;
    let high = (sequence >> 32) as u32;
    row_len.rotate_left(7)
        ^ low.rotate_left(11)
        ^ high.rotate_left(19)
        ^ header_guard.rotate_left(3)
        ^ 0xa5a5_5a5a
}

pub fn encode(channel_limit: u16, rows: &[Row<'_>]) -> Result<Vec<u8>, EncodeError> {
    if channel_limit == 0 {
        return Err(row_error(0, "channel limit must be non-zero"));
    }
    let row_count = u32::try_from(rows.len()).map_err(|_| row_error(0, "too many rows"))?;
    let mut file_len = HEADER_LEN as u64;
    for (index, row) in rows.iter().enumerate() {
        if row.channel_id == 0 || row.channel_id > channel_limit {
            return Err(row_error(index, "channel id outside declared limit"));
        }
        if row.priority > MAX_PRIORITY {
            return Err(row_error(index, "priority outside 0..=7"));
        }
        let row_len = ROW_HEADER_LEN
            .checked_add(row.payload.len())
            .and_then(|n| n.checked_add(ROW_TRAILER_LEN))
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| row_error(index, "row is too large"))?;
        file_len = file_len
            .checked_add(row_len as u64)
            .ok_or_else(|| row_error(index, "file length overflow"))?;
    }

    let mut out = Vec::with_capacity(file_len as usize);
    out.extend_from_slice(&encode_header(Header {
        row_count,
        channel_limit,
        file_len,
    }));
    let mut terminals = vec![false; channel_limit as usize + 1];
    for (index, row) in rows.iter().enumerate() {
        if terminals[row.channel_id as usize] {
            return Err(row_error(index, "message follows a terminated channel"));
        }
        let row_len = (ROW_HEADER_LEN + row.payload.len() + ROW_TRAILER_LEN) as u32;
        let header = encode_row_header(
            row_len,
            row.channel_id,
            row.priority,
            row.state as u8,
            index as u64,
            row.payload.len() as u32,
        );
        let header_guard = u32_at(&header, ROW_GUARD_OFFSET);
        out.extend_from_slice(&header);
        out.extend_from_slice(row.payload);
        out.extend_from_slice(ROW_TRAILER);
        out.extend_from_slice(&closure_code(row_len, index as u64, header_guard).to_le_bytes());
        terminals[row.channel_id as usize] = row.state == ChannelState::Terminated;
    }
    Ok(out)
}

fn row_error(row_index: usize, message: &str) -> EncodeError {
    EncodeError {
        row_index,
        message: message.into(),
    }
}

pub struct Encoder {
    channel_limit: u16,
    buf: Vec<u8>,
    row_count: u32,
    terminals: Vec<bool>,
}

impl Encoder {
    pub fn new(channel_limit: u16) -> Result<Self, EncodeError> {
        if channel_limit == 0 {
            return Err(row_error(0, "channel limit must be non-zero"));
        }
        let mut buf = Vec::new();
        buf.try_reserve(HEADER_LEN)
            .map_err(|_| row_error(0, "allocation failed"))?;
        buf.resize(HEADER_LEN, 0);
        Ok(Self {
            channel_limit,
            buf,
            row_count: 0,
            terminals: vec![false; channel_limit as usize + 1],
        })
    }

    pub fn with_capacity(channel_limit: u16, bytes: usize) -> Result<Self, EncodeError> {
        let mut encoder = Self::new(channel_limit)?;
        encoder
            .buf
            .try_reserve(bytes.saturating_sub(HEADER_LEN))
            .map_err(|_| row_error(0, "allocation failed"))?;
        Ok(encoder)
    }

    pub fn push(&mut self, row: Row<'_>) -> Result<(), EncodeError> {
        let index = self.row_count as usize;
        if row.channel_id == 0 || row.channel_id > self.channel_limit {
            return Err(row_error(index, "channel id outside declared limit"));
        }
        if row.priority > MAX_PRIORITY {
            return Err(row_error(index, "priority outside 0..=7"));
        }
        if self.terminals[row.channel_id as usize] {
            return Err(row_error(index, "message follows a terminated channel"));
        }
        let row_len = ROW_HEADER_LEN
            .checked_add(row.payload.len())
            .and_then(|n| n.checked_add(ROW_TRAILER_LEN))
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| row_error(index, "row is too large"))?;
        self.row_count = self
            .row_count
            .checked_add(1)
            .ok_or_else(|| row_error(index, "too many rows"))?;
        let header = encode_row_header(
            row_len,
            row.channel_id,
            row.priority,
            row.state as u8,
            index as u64,
            row.payload.len() as u32,
        );
        let header_guard = u32_at(&header, ROW_GUARD_OFFSET);
        self.buf.extend_from_slice(&header);
        self.buf.extend_from_slice(row.payload);
        self.buf.extend_from_slice(ROW_TRAILER);
        self.buf
            .extend_from_slice(&closure_code(row_len, index as u64, header_guard).to_le_bytes());
        self.terminals[row.channel_id as usize] = row.state == ChannelState::Terminated;
        Ok(())
    }

    pub fn finish(mut self) -> Vec<u8> {
        let header = encode_header(Header {
            row_count: self.row_count,
            channel_limit: self.channel_limit,
            file_len: self.buf.len() as u64,
        });
        self.buf[..HEADER_LEN].copy_from_slice(&header);
        self.buf
    }
}
