use crate::format::{
    Entry, HEADER_LEN, Header, ParseError, RECORD_LEN, RECORD_MAGIC, decode_header, decode_record,
    guard_record, validate_entry,
};
use std::fs::File;
use std::io::{self, BufReader, Read};
use std::path::Path;

const READ_CHUNK: usize = 64 * 1024;
const READ_BUFFER: usize = 256 * 1024;

#[derive(Clone, Debug)]
pub struct Index {
    pub header: Header,
    pub entries: Vec<Entry>,
    pub errors: Vec<ParseError>,
}

impl Index {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ParseError> {
        parse_file(path)
    }
}

#[derive(Clone, Debug)]
pub struct ScanStats {
    pub header: Header,
    pub records_seen: u64,
    pub entries: u64,
    pub bytes_scanned: u64,
    pub errors: Vec<ParseError>,
}

fn io_error(offset: u64, error: io::Error) -> ParseError {
    ParseError::at(
        offset,
        offset,
        crate::format::ErrorKind::Io {
            message: error.to_string(),
        },
    )
}

fn read_header<R: Read>(reader: &mut R) -> Result<Header, ParseError> {
    let mut raw = [0u8; HEADER_LEN];
    let mut got = 0;
    while got < HEADER_LEN {
        match reader.read(&mut raw[got..]) {
            Ok(0) => {
                return Err(ParseError::at(
                    0,
                    got as u64,
                    crate::format::ErrorKind::TruncatedHeader { got },
                ));
            }
            Ok(n) => got += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(io_error(got as u64, error)),
        }
    }
    decode_header(&raw)
}

pub fn parse_file(path: impl AsRef<Path>) -> Result<Index, ParseError> {
    let file = File::open(path).map_err(|error| io_error(0, error))?;
    let len = file.metadata().map(|meta| meta.len()).ok();
    parse_reader_with_len(BufReader::with_capacity(READ_BUFFER, file), len)
}

pub fn parse_bytes(data: &[u8]) -> Result<Index, ParseError> {
    parse_reader_with_len(data, Some(data.len() as u64))
}

pub fn parse_reader<R: Read>(mut reader: R) -> Result<Index, ParseError> {
    parse_reader_with_len(&mut reader, None)
}

fn parse_reader_with_len<R: Read>(
    mut reader: R,
    actual_len: Option<u64>,
) -> Result<Index, ParseError> {
    let header = read_header(&mut reader)?;
    let mut entries = Vec::with_capacity(header.entry_count as usize);
    let stats = scan_body(&mut reader, &header, actual_len, |entry| {
        entries.push(entry)
    })?;
    Ok(Index {
        header,
        entries,
        errors: stats.errors,
    })
}

pub fn baseline_file(path: impl AsRef<Path>) -> Result<(Header, Vec<Entry>), ParseError> {
    let file = File::open(path).map_err(|error| io_error(0, error))?;
    let mut reader = BufReader::with_capacity(READ_BUFFER, file);
    let header = read_header(&mut reader)?;
    let count = (header.index_len as usize) / RECORD_LEN;
    let mut entries = Vec::with_capacity(count);
    let mut raw = [0u8; RECORD_LEN];
    for _ in 0..count {
        reader
            .read_exact(&mut raw)
            .map_err(|error| io_error(HEADER_LEN as u64, error))?;
        let (entry, _, _, _) = decode_record(&raw);
        entries.push(entry);
    }
    Ok((header, entries))
}

pub fn baseline_bytes(data: &[u8]) -> Result<(Header, Vec<Entry>), ParseError> {
    let raw_header: &[u8; HEADER_LEN] = data
        .get(..HEADER_LEN)
        .ok_or_else(|| {
            ParseError::at(
                0,
                0,
                crate::format::ErrorKind::TruncatedHeader { got: data.len() },
            )
        })?
        .try_into()
        .unwrap();
    let header = decode_header(raw_header)?;
    let end = HEADER_LEN + header.index_len as usize;
    let body = data.get(HEADER_LEN..end).ok_or_else(|| {
        ParseError::at(
            HEADER_LEN as u64,
            HEADER_LEN as u64,
            crate::format::ErrorKind::TruncatedRecord {
                got: data.len().saturating_sub(HEADER_LEN),
                need: header.index_len as usize,
            },
        )
    })?;
    let mut entries = Vec::with_capacity(header.entry_count as usize);
    for raw in body.as_chunks::<RECORD_LEN>().0 {
        let (entry, _, _, _) = decode_record(raw);
        entries.push(entry);
    }
    Ok((header, entries))
}

#[inline(always)]
fn validate_record(
    raw: &[u8],
    header: &Header,
    previous_sequence: Option<u32>,
    record_offset: u64,
) -> Result<Entry, ParseError> {
    let (entry, reserved, record_len, actual_guard) = decode_record(raw);
    if record_len as usize != RECORD_LEN {
        return Err(ParseError::at(
            record_offset,
            record_offset + 4,
            crate::format::ErrorKind::BadRecordLength { got: record_len },
        )
        .with_sequence(entry.sequence));
    }
    let expected_guard = guard_record(raw);
    if expected_guard != actual_guard {
        return Err(ParseError::at(
            record_offset,
            record_offset + 32,
            crate::format::ErrorKind::BadRecordGuard {
                expected: expected_guard,
                actual: actual_guard,
            },
        )
        .with_sequence(entry.sequence));
    }
    validate_entry(&entry, reserved, header, previous_sequence, record_offset)?;
    Ok(entry)
}

struct ChunkScanner<'a, R> {
    reader: &'a mut R,
    buf: Vec<u8>,
    pos: usize,
    base: u64,
    limit: u64,
    eof: bool,
}

impl<'a, R: Read> ChunkScanner<'a, R> {
    fn new(reader: &'a mut R, start: u64, limit: u64) -> Self {
        ChunkScanner {
            reader,
            buf: Vec::with_capacity(READ_CHUNK + RECORD_LEN),
            pos: 0,
            base: start,
            limit,
            eof: false,
        }
    }

    #[inline(always)]
    fn offset(&self) -> u64 {
        self.base + self.pos as u64
    }

    #[inline(always)]
    fn available(&self) -> usize {
        self.buf.len() - self.pos
    }

    #[inline(always)]
    fn ensure(&mut self, need: usize) -> io::Result<usize> {
        if self.available() >= need {
            return Ok(need);
        }
        if self.pos > 0 {
            let available = self.available();
            self.buf.copy_within(self.pos.., 0);
            self.base += self.pos as u64;
            self.buf.truncate(available);
            self.pos = 0;
        }

        while self.buf.len() < need && !self.eof {
            let already = self.base + self.buf.len() as u64;
            let left = self.limit.saturating_sub(already);
            if left == 0 {
                break;
            }
            let want = (left.min(READ_CHUNK as u64)) as usize;
            let old_len = self.buf.len();
            self.buf.resize(old_len + want, 0);
            let read = self.reader.read(&mut self.buf[old_len..])?;
            self.buf.truncate(old_len + read);
            if read == 0 {
                self.eof = true;
            }
        }
        Ok(self.available().min(need))
    }

    #[inline(always)]
    fn peek4(&self) -> [u8; 4] {
        self.buf[self.pos..self.pos + 4].try_into().unwrap()
    }

    #[inline(always)]
    fn record(&self) -> &[u8] {
        &self.buf[self.pos..self.pos + RECORD_LEN]
    }

    #[inline(always)]
    fn advance(&mut self, amount: usize) {
        self.pos += amount;
    }
}

pub fn scan_reader<R: Read, F: FnMut(Entry)>(
    mut reader: R,
    visit: F,
) -> Result<ScanStats, ParseError> {
    let header = read_header(&mut reader)?;
    scan_body(&mut reader, &header, None, visit)
}

fn scan_body<R: Read, F: FnMut(Entry)>(
    reader: &mut R,
    header: &Header,
    actual_len: Option<u64>,
    mut visit: F,
) -> Result<ScanStats, ParseError> {
    let nominal_end = HEADER_LEN as u64 + header.index_len as u64;
    let inferred_text_start = actual_len
        .map(|len| len.saturating_sub(header.text_len as u64))
        .filter(|start| *start >= HEADER_LEN as u64);
    let mut index_end = nominal_end;
    let mut shifted_text_start = None;
    if let (Some(len), Some(inferred)) = (actual_len, inferred_text_start) {
        if len < nominal_end {
            index_end = len;
        } else if len > header.file_len && inferred > nominal_end {
            index_end = inferred.min(len);
        } else if len < header.file_len && inferred < nominal_end {
            shifted_text_start = Some(inferred);
        }
    }
    let mut scanner = ChunkScanner::new(reader, HEADER_LEN as u64, index_end);
    let mut errors = Vec::new();
    let mut previous_sequence = None;
    let mut expected = HEADER_LEN as u64;
    let mut resyncing = false;
    let mut records_seen = 0u64;
    let mut entries = 0u64;

    while scanner.offset() < index_end {
        let offset = scanner.offset();
        if !resyncing && offset == expected {
            if shifted_text_start.is_some_and(|start| offset >= start) {
                break;
            }
            let available = scanner
                .ensure(RECORD_LEN)
                .map_err(|error| io_error(offset, error))?;
            if available < RECORD_LEN {
                errors.push(ParseError::at(
                    offset,
                    offset,
                    crate::format::ErrorKind::TruncatedRecord {
                        got: available,
                        need: RECORD_LEN,
                    },
                ));
                break;
            }
            let raw = scanner.record();
            if &raw[0..4] != RECORD_MAGIC {
                errors.push(ParseError::at(
                    offset,
                    offset,
                    crate::format::ErrorKind::BadRecordMarker {
                        found: raw[0..4].try_into().unwrap(),
                    },
                ));
                resyncing = true;
                scanner.advance(1);
                continue;
            }

            records_seen += 1;
            match validate_record(raw, header, previous_sequence, offset) {
                Ok(entry) => {
                    previous_sequence = Some(entry.sequence);
                    expected = offset + RECORD_LEN as u64;
                    entries += 1;
                    visit(entry);
                    scanner.advance(RECORD_LEN);
                }
                Err(error) => {
                    errors.push(error);
                    resyncing = true;
                    scanner.advance(1);
                }
            }
            continue;
        }

        let available = scanner.ensure(4).map_err(|error| io_error(offset, error))?;
        if available < 4 {
            break;
        }

        let found = scanner.peek4();
        if &found != RECORD_MAGIC {
            scanner.advance(1);
            continue;
        }

        let available = scanner
            .ensure(RECORD_LEN)
            .map_err(|error| io_error(offset, error))?;
        if available < RECORD_LEN {
            errors.push(ParseError::at(
                offset,
                offset,
                crate::format::ErrorKind::TruncatedRecord {
                    got: available,
                    need: RECORD_LEN,
                },
            ));
            break;
        }

        records_seen += 1;
        let raw = scanner.record();
        match validate_record(raw, header, previous_sequence, offset) {
            Ok(entry) => {
                previous_sequence = Some(entry.sequence);
                expected = offset + RECORD_LEN as u64;
                entries += 1;
                visit(entry);
                resyncing = false;
                scanner.advance(RECORD_LEN);
            }
            Err(error) => {
                errors.push(error);
                resyncing = true;
                scanner.advance(1);
            }
        }
    }

    Ok(ScanStats {
        header: *header,
        records_seen,
        entries,
        bytes_scanned: scanner.offset().saturating_sub(HEADER_LEN as u64),
        errors,
    })
}
