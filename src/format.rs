use std::fmt;

pub const MAGIC: &[u8; 4] = b"STI1";
pub const RECORD_MAGIC: &[u8; 4] = b"STIX";
pub const VERSION: u8 = 1;
pub const HEADER_LEN: usize = 48;
pub const RECORD_LEN: usize = 36;
pub const MAX_TEXT_ENCODING: u32 = 2;

pub const FLAG_FORCED: u16 = 0x0001;
pub const FLAG_COMMENT: u16 = 0x0002;
pub const KNOWN_FLAGS: u16 = FLAG_FORCED | FLAG_COMMENT;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Header {
    pub entry_count: u32,
    pub index_len: u32,
    pub text_offset: u32,
    pub text_len: u32,
    pub duration_ms: u32,
    pub max_layer: u16,
    pub file_len: u64,
    pub text_encoding: u32,
}

impl Header {
    pub fn healthy(
        entry_count: u32,
        text_len: u32,
        duration_ms: u32,
        max_layer: u16,
        text_encoding: u32,
    ) -> Self {
        let index_len = entry_count
            .checked_mul(RECORD_LEN as u32)
            .expect("index length overflow");
        let text_offset = HEADER_LEN as u32 + index_len;
        Header {
            entry_count,
            index_len,
            text_offset,
            text_len,
            duration_ms,
            max_layer,
            file_len: text_offset as u64 + text_len as u64,
            text_encoding,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Entry {
    pub sequence: u32,
    pub start_ms: u32,
    pub end_ms: u32,
    pub text_offset: u32,
    pub text_len: u32,
    pub layer: u16,
    pub flags: u16,
}

impl Entry {
    pub fn text<'a>(&self, text_section: &'a [u8]) -> Option<&'a [u8]> {
        let start = self.text_offset as usize;
        let end = start.checked_add(self.text_len as usize)?;
        text_section.get(start..end)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    Io {
        message: String,
    },
    TruncatedHeader {
        got: usize,
    },
    BadHeader {
        field: &'static str,
        value: u64,
    },
    BadHeaderGuard {
        expected: u32,
        actual: u32,
    },
    BadRecordMarker {
        found: [u8; 4],
    },
    TruncatedRecord {
        got: usize,
        need: usize,
    },
    BadRecordLength {
        got: u16,
    },
    BadRecordGuard {
        expected: u32,
        actual: u32,
    },
    BadSequence {
        previous: u32,
        got: u32,
    },
    BadInterval {
        start: u32,
        end: u32,
        duration: u32,
    },
    TextOutOfBounds {
        offset: u32,
        len: u32,
        text_len: u32,
    },
    BadLayer {
        layer: u16,
        max_layer: u16,
    },
    BadFlags {
        flags: u16,
    },
    BadReserved {
        value: u16,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError {
    /// Start of the rejected record (or the header).
    pub offset: u64,
    /// Byte offset of the field that made the joint check fail.
    pub field_offset: u64,
    pub sequence: Option<u32>,
    pub kind: ErrorKind,
}

impl ParseError {
    pub(crate) fn at(offset: u64, field_offset: u64, kind: ErrorKind) -> Self {
        ParseError {
            offset,
            field_offset,
            sequence: None,
            kind,
        }
    }

    pub(crate) fn with_sequence(mut self, sequence: u32) -> Self {
        self.sequence = Some(sequence);
        self
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "offset {} (field {}): {:?}",
            self.offset, self.field_offset, self.kind
        )
    }
}

impl std::error::Error for ParseError {}

pub(crate) fn guard(bytes: &[u8]) -> u32 {
    let mut h = 0xa5a5_5a5au32;
    for (index, chunk) in bytes.as_chunks::<4>().0.iter().enumerate() {
        let word = u32::from_le_bytes(*chunk);
        h = h.rotate_left(3) ^ word.rotate_left((index as u32 * 7) & 31);
    }
    h ^ 0x3c3c_c3c3
}

#[inline(always)]
pub(crate) fn guard_record(raw: &[u8]) -> u32 {
    let mut h = 0xa5a5_5a5a_d3d3_2c2cu64;
    for offset in [0usize, 8, 16, 24] {
        let word = u64::from_le_bytes(raw[offset..offset + 8].try_into().unwrap());
        h = h.rotate_left(9) ^ word;
    }
    (h ^ (h >> 32)) as u32
}

pub fn encode_header(header: &Header) -> [u8; HEADER_LEN] {
    let mut out = [0u8; HEADER_LEN];
    out[0..4].copy_from_slice(MAGIC);
    out[4] = VERSION;
    out[5] = HEADER_LEN as u8;
    out[6] = RECORD_LEN as u8;
    out[7] = 0;
    out[8..12].copy_from_slice(&header.entry_count.to_le_bytes());
    out[12..16].copy_from_slice(&header.index_len.to_le_bytes());
    out[16..20].copy_from_slice(&header.text_offset.to_le_bytes());
    out[20..24].copy_from_slice(&header.text_len.to_le_bytes());
    out[24..28].copy_from_slice(&header.duration_ms.to_le_bytes());
    out[28..30].copy_from_slice(&header.max_layer.to_le_bytes());
    out[32..40].copy_from_slice(&header.file_len.to_le_bytes());
    out[40..44].copy_from_slice(&header.text_encoding.to_le_bytes());
    let check = guard(&out[..44]);
    out[44..48].copy_from_slice(&check.to_le_bytes());
    out
}

fn u16_at(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(bytes[offset..offset + 2].try_into().unwrap())
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

fn header_error(field_offset: usize, field: &'static str, value: u64) -> ParseError {
    ParseError::at(
        0,
        field_offset as u64,
        ErrorKind::BadHeader { field, value },
    )
}

pub fn decode_header(raw: &[u8; HEADER_LEN]) -> Result<Header, ParseError> {
    if &raw[0..4] != MAGIC {
        return Err(header_error(0, "magic", u32_at(raw, 0) as u64));
    }
    if raw[4] != VERSION {
        return Err(header_error(4, "version", raw[4] as u64));
    }
    if raw[5] as usize != HEADER_LEN {
        return Err(header_error(5, "header_len", raw[5] as u64));
    }
    if raw[6] as usize != RECORD_LEN {
        return Err(header_error(6, "record_len", raw[6] as u64));
    }
    if raw[7] != 0 {
        return Err(header_error(7, "header_flags", raw[7] as u64));
    }

    let header = Header {
        entry_count: u32_at(raw, 8),
        index_len: u32_at(raw, 12),
        text_offset: u32_at(raw, 16),
        text_len: u32_at(raw, 20),
        duration_ms: u32_at(raw, 24),
        max_layer: u16_at(raw, 28),
        file_len: u64_at(raw, 32),
        text_encoding: u32_at(raw, 40),
    };

    let needed_index = (header.entry_count as u64) * RECORD_LEN as u64;
    if needed_index > header.index_len as u64 {
        return Err(header_error(8, "entry_count", header.entry_count as u64));
    }
    if HEADER_LEN as u64 + header.index_len as u64 != header.text_offset as u64 {
        return Err(header_error(12, "index_len", header.index_len as u64));
    }
    if header.text_offset as u64 + header.text_len as u64 != header.file_len {
        return Err(header_error(16, "text_offset", header.text_offset as u64));
    }
    if header.duration_ms == 0 {
        return Err(header_error(24, "duration_ms", 0));
    }
    if header.max_layer == 0 {
        return Err(header_error(28, "max_layer", 0));
    }
    if header.text_encoding > MAX_TEXT_ENCODING {
        return Err(header_error(
            40,
            "text_encoding",
            header.text_encoding as u64,
        ));
    }
    if u16_at(raw, 30) != 0 {
        return Err(header_error(30, "reserved", u16_at(raw, 30) as u64));
    }

    let expected = guard(&raw[..44]);
    let actual = u32_at(raw, 44);
    if expected != actual {
        return Err(ParseError::at(
            0,
            44,
            ErrorKind::BadHeaderGuard { expected, actual },
        ));
    }
    Ok(header)
}

pub fn encode_record(entry: &Entry) -> [u8; RECORD_LEN] {
    let mut out = [0u8; RECORD_LEN];
    out[0..4].copy_from_slice(RECORD_MAGIC);
    out[4..6].copy_from_slice(&(RECORD_LEN as u16).to_le_bytes());
    out[6..10].copy_from_slice(&entry.sequence.to_le_bytes());
    out[10..14].copy_from_slice(&entry.start_ms.to_le_bytes());
    out[14..18].copy_from_slice(&entry.end_ms.to_le_bytes());
    out[18..22].copy_from_slice(&entry.text_offset.to_le_bytes());
    out[22..26].copy_from_slice(&entry.text_len.to_le_bytes());
    out[26..28].copy_from_slice(&entry.layer.to_le_bytes());
    out[28..30].copy_from_slice(&entry.flags.to_le_bytes());
    let check = guard_record(&out);
    out[32..36].copy_from_slice(&check.to_le_bytes());
    out
}

pub(crate) fn decode_record(raw: &[u8]) -> (Entry, u16, u16, u32) {
    let entry = Entry {
        sequence: u32_at(raw, 6),
        start_ms: u32_at(raw, 10),
        end_ms: u32_at(raw, 14),
        text_offset: u32_at(raw, 18),
        text_len: u32_at(raw, 22),
        layer: u16_at(raw, 26),
        flags: u16_at(raw, 28),
    };
    (entry, u16_at(raw, 30), u16_at(raw, 4), u32_at(raw, 32))
}

#[inline(always)]
pub(crate) fn validate_entry(
    entry: &Entry,
    reserved: u16,
    header: &Header,
    previous_sequence: Option<u32>,
    record_offset: u64,
) -> Result<(), ParseError> {
    let field = |field_offset: usize, kind: ErrorKind| {
        ParseError::at(record_offset, record_offset + field_offset as u64, kind)
            .with_sequence(entry.sequence)
    };

    if let Some(previous) = previous_sequence {
        if entry.sequence <= previous {
            return Err(field(
                6,
                ErrorKind::BadSequence {
                    previous,
                    got: entry.sequence,
                },
            ));
        }
    } else if entry.sequence == 0 {
        return Err(field(
            6,
            ErrorKind::BadSequence {
                previous: 0,
                got: 0,
            },
        ));
    }
    if entry.start_ms >= entry.end_ms || entry.end_ms > header.duration_ms {
        return Err(field(
            10,
            ErrorKind::BadInterval {
                start: entry.start_ms,
                end: entry.end_ms,
                duration: header.duration_ms,
            },
        ));
    }

    let text_end = entry.text_offset as u64 + entry.text_len as u64;
    if text_end > header.text_len as u64 {
        return Err(field(
            18,
            ErrorKind::TextOutOfBounds {
                offset: entry.text_offset,
                len: entry.text_len,
                text_len: header.text_len,
            },
        ));
    }
    if entry.layer == 0 || entry.layer > header.max_layer {
        return Err(field(
            26,
            ErrorKind::BadLayer {
                layer: entry.layer,
                max_layer: header.max_layer,
            },
        ));
    }
    if entry.flags & !KNOWN_FLAGS != 0 {
        return Err(field(28, ErrorKind::BadFlags { flags: entry.flags }));
    }
    if reserved != 0 {
        return Err(field(30, ErrorKind::BadReserved { value: reserved }));
    }
    Ok(())
}

pub fn build_index(
    entries: &[Entry],
    text: &[u8],
    duration_ms: u32,
    max_layer: u16,
    text_encoding: u32,
) -> Vec<u8> {
    let count = u32::try_from(entries.len()).expect("too many entries");
    let text_len = u32::try_from(text.len()).expect("text section too large");
    let header = Header::healthy(count, text_len, duration_ms, max_layer, text_encoding);
    assert_eq!(header.text_offset as u64 + text_len as u64, header.file_len);

    let mut out = Vec::with_capacity(header.file_len as usize);
    out.extend_from_slice(&encode_header(&header));
    for entry in entries {
        out.extend_from_slice(&encode_record(entry));
    }
    out.extend_from_slice(text);
    out
}

pub fn build_header_only(header: &Header) -> Vec<u8> {
    encode_header(header).to_vec()
}
