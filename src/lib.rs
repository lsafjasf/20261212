//! Binary table format "BTB1" with joint validation of column widths,
//! row length, trailing padding and the row-end marker.
//!
//! Layout:
//!   header:  magic "BTB1" | u16 ncols | per-col (u8 kind, u16 width, u8 term)
//!            | u8 pad_byte | u8 max_pad | u8 marker_len | marker bytes
//!   row:     u32 payload_len | payload (columns + padding) | marker
//!
//! Joint validation per row:
//!   1. the row-end marker must sit exactly at row_start + 4 + payload_len;
//!   2. fixed columns consume exactly their declared width, variable columns
//!      end at their terminator within [max, payload limit);
//!   3. bytes between the last column and the payload limit must all be
//!      `pad_byte` and at most `max_pad` long.
//!
//! Any disagreement rejects the row (no misaligned output) and triggers
//! resynchronisation so following healthy rows are still recovered.
//!
//! Error offsets are deterministic detection points.

pub const MAGIC: &[u8; 4] = b"BTB1";
pub const MAX_ROW_PAYLOAD: usize = 1 << 20;
pub const MAX_MARKER_LEN: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColSpec {
    Fixed(u16),
    Var { max: u16, term: u8 },
}

#[derive(Clone, Debug)]
pub struct TableSpec {
    pub cols: Vec<ColSpec>,
    pub pad_byte: u8,
    pub max_pad: usize,
    pub marker: Vec<u8>,
}

impl Default for TableSpec {
    fn default() -> Self {
        TableSpec {
            cols: Vec::new(),
            pad_byte: 0x00,
            max_pad: 7,
            marker: vec![0x1E, 0x0A],
        }
    }
}

impl TableSpec {
    pub fn max_payload(&self) -> usize {
        let mut n = self.max_pad;
        for c in &self.cols {
            n += match *c {
                ColSpec::Fixed(w) => w as usize,
                ColSpec::Var { max, .. } => max as usize + 1,
            };
        }
        n.min(MAX_ROW_PAYLOAD)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    BadHeader,
    /// Joint check failed: no row-end marker at the length-declared offset.
    MarkerMismatch,
    /// Variable column terminator missing before the payload limit.
    MissingTerminator { col: usize },
    /// Non-padding byte inside the trailing padding region.
    InvalidPadding,
    /// Padding region longer than `max_pad`.
    ExcessivePadding,
    /// Columns do not fit inside the declared payload length.
    LengthUnderflow,
    /// Input ended in the middle of a row.
    Truncated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError {
    /// Absolute byte offset where the inconsistency was detected.
    pub offset: u64,
    /// Index of the row being parsed when the error was detected.
    pub row: u64,
    pub kind: ErrorKind,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "row {} at offset {}: {:?}",
            self.row, self.offset, self.kind
        )
    }
}

impl std::error::Error for ParseError {}

pub fn encode_header(spec: &TableSpec) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + spec.cols.len() * 4);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(spec.cols.len() as u16).to_le_bytes());
    for c in &spec.cols {
        match *c {
            ColSpec::Fixed(w) => {
                out.push(0);
                out.extend_from_slice(&w.to_le_bytes());
                out.push(0);
            }
            ColSpec::Var { max, term } => {
                out.push(1);
                out.extend_from_slice(&max.to_le_bytes());
                out.push(term);
            }
        }
    }
    out.push(spec.pad_byte);
    out.push(spec.max_pad as u8);
    out.push(spec.marker.len() as u8);
    out.extend_from_slice(&spec.marker);
    out
}

pub fn decode_header(buf: &[u8]) -> Result<(TableSpec, usize), ParseError> {
    let bad = |offset: u64| ParseError {
        offset,
        row: 0,
        kind: ErrorKind::BadHeader,
    };
    if buf.len() < 7 || &buf[..4] != MAGIC {
        return Err(bad(0));
    }
    let ncols = u16::from_le_bytes([buf[4], buf[5]]) as usize;
    let mut pos = 6;
    let mut cols = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        if pos + 4 > buf.len() {
            return Err(bad(pos as u64));
        }
        let kind = buf[pos];
        let width = u16::from_le_bytes([buf[pos + 1], buf[pos + 2]]);
        let term = buf[pos + 3];
        cols.push(match kind {
            0 => ColSpec::Fixed(width),
            1 => ColSpec::Var { max: width, term },
            _ => return Err(bad(pos as u64)),
        });
        pos += 4;
    }
    if pos + 3 > buf.len() {
        return Err(bad(pos as u64));
    }
    let pad_byte = buf[pos];
    let max_pad = buf[pos + 1] as usize;
    let mlen = buf[pos + 2] as usize;
    pos += 3;
    if mlen == 0 || mlen > MAX_MARKER_LEN || pos + mlen > buf.len() {
        return Err(bad(pos as u64));
    }
    let marker = buf[pos..pos + mlen].to_vec();
    pos += mlen;
    Ok((
        TableSpec {
            cols,
            pad_byte,
            max_pad,
            marker,
        },
        pos,
    ))
}

/// Encodes rows according to a `TableSpec`. Used by tests and the benchmark
/// to produce well-formed streams (and, after corruption, broken ones).
pub struct Encoder {
    spec: TableSpec,
}

impl Encoder {
    pub fn new(spec: TableSpec) -> Self {
        Encoder { spec }
    }

    pub fn spec(&self) -> &TableSpec {
        &self.spec
    }

    pub fn header(&self) -> Vec<u8> {
        encode_header(&self.spec)
    }

    /// Encodes one row: u32 payload_len | columns | padding | marker.
    /// `cols` must match the spec; variable column data must not contain
    /// its terminator byte. Padding aligns the payload to `max_pad + 1`.
    pub fn row(&self, cols: &[&[u8]]) -> Vec<u8> {
        assert_eq!(cols.len(), self.spec.cols.len());
        let align = self.spec.max_pad + 1;
        let mut payload = Vec::new();
        for (cspec, data) in self.spec.cols.iter().zip(cols) {
            match *cspec {
                ColSpec::Fixed(w) => {
                    assert_eq!(data.len(), w as usize);
                    payload.extend_from_slice(data);
                }
                ColSpec::Var { max, term } => {
                    assert!(data.len() <= max as usize);
                    assert!(!data.contains(&term));
                    payload.extend_from_slice(data);
                    payload.push(term);
                }
            }
        }
        let pad = (align - (payload.len() % align)) % align;
        payload.extend(std::iter::repeat_n(self.spec.pad_byte, pad));
        let mut out = Vec::with_capacity(4 + payload.len() + self.spec.marker.len());
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&payload);
        out.extend_from_slice(&self.spec.marker);
        out
    }
}

/// (start, end) byte ranges of the columns of one row, relative to the
/// parse buffer.
type ColRanges = Vec<(usize, usize)>;

/// Row sink: receives the parse buffer and the column ranges of one row.
pub type RowSink<'a> = dyn FnMut(&[u8], &[(usize, usize)]) + 'a;

fn find_byte(hay: &[u8], b: u8) -> Option<usize> {
    hay.iter().position(|&x| x == b)
}

fn find_marker(hay: &[u8], marker: &[u8], from: usize) -> Option<usize> {
    let mut i = from;
    while i + marker.len() <= hay.len() {
        let t = find_byte(&hay[i..], marker[0])?;
        let at = i + t;
        if at + marker.len() > hay.len() {
            return None;
        }
        if &hay[at..at + marker.len()] == marker {
            return Some(at);
        }
        i = at + 1;
    }
    None
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub rows: u64,
    pub errors: u64,
    pub bytes: u64,
}

const CHUNK: usize = 4 << 20;

/// Streaming parse with full joint validation. `sink` receives the buffer
/// slice and the column ranges of every healthy row; `on_err` receives one
/// `ParseError` per corrupt row. Corrupt rows are never emitted to `sink`.
pub fn parse_reader_validating<R: std::io::Read>(
    spec: &TableSpec,
    mut r: R,
    sink: &mut RowSink<'_>,
    on_err: &mut dyn FnMut(ParseError),
) -> std::io::Result<Stats> {
    let mut buf: Vec<u8> = Vec::with_capacity(CHUNK);
    let mut base: u64 = 0;
    let mut stats = Stats::default();
    let mut ranges: Vec<(usize, usize)> = Vec::with_capacity(spec.cols.len());
    let mut scratch: Vec<(usize, usize)> = Vec::with_capacity(spec.cols.len());
    let mut chunk = vec![0u8; CHUNK];
    let mut eof = false;
    let max_payload = spec.max_payload();
    while !eof {
        let n = r.read(&mut chunk)?;
        if n == 0 {
            eof = true;
        } else {
            buf.extend_from_slice(&chunk[..n]);
        }
        let mut pos = 0usize;
        while pos < buf.len() {
            match validate_row(spec, max_payload, &buf, pos, &mut ranges) {
                Ok(consumed) => {
                    sink(&buf, &ranges);
                    stats.rows += 1;
                    pos += consumed;
                }
                Err((ErrorKind::Truncated, _)) if !eof => break,
                Err((kind, off)) => {
                    on_err(ParseError {
                        offset: base + off as u64,
                        row: stats.rows + stats.errors,
                        kind,
                    });
                    stats.errors += 1;
                    match resync(spec, max_payload, &buf, pos, &mut scratch) {
                        Some(next) => pos = next,
                        None if !eof => break,
                        None => {
                            pos = buf.len();
                        }
                    }
                }
            }
        }
        stats.bytes += pos as u64;
        buf.drain(..pos);
        base += pos as u64;
    }
    Ok(stats)
}

/// Baseline parser: trusts the length prefix, performs no marker, padding
/// or exact-consumption checks. Used to quantify validation overhead.
pub fn parse_reader_baseline<R: std::io::Read>(
    spec: &TableSpec,
    mut r: R,
    sink: &mut RowSink<'_>,
) -> std::io::Result<Stats> {
    let mut buf: Vec<u8> = Vec::with_capacity(CHUNK);
    let mut stats = Stats::default();
    let mut ranges: Vec<(usize, usize)> = Vec::with_capacity(spec.cols.len());
    let mut chunk = vec![0u8; CHUNK];
    let mlen = spec.marker.len();
    let mut eof = false;
    while !eof {
        let n = r.read(&mut chunk)?;
        if n == 0 {
            eof = true;
        } else {
            buf.extend_from_slice(&chunk[..n]);
        }
        let mut pos = 0usize;
        while pos + 4 <= buf.len() {
            let payload_len =
                u32::from_le_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]) as usize;
            let end = pos + 4 + payload_len + mlen;
            if end > buf.len() {
                break;
            }
            ranges.clear();
            let mut p = pos + 4;
            let limit = pos + 4 + payload_len;
            let mut ok = true;
            for c in &spec.cols {
                match *c {
                    ColSpec::Fixed(w) => {
                        ranges.push((p, p + w as usize));
                        p += w as usize;
                    }
                    ColSpec::Var { term, .. } => match find_byte(&buf[p..limit], term) {
                        Some(t) => {
                            ranges.push((p, p + t));
                            p += t + 1;
                        }
                        None => {
                            ok = false;
                            break;
                        }
                    },
                }
            }
            if ok {
                sink(&buf, &ranges);
                stats.rows += 1;
            } else {
                stats.errors += 1;
            }
            pos = end;
        }
        stats.bytes += pos as u64;
        buf.drain(..pos);
    }
    Ok(stats)
}

/// Convenience: parse a whole in-memory buffer with validation, returning
/// the column data of healthy rows and all errors.
pub fn parse_slice(
    spec: &TableSpec,
    data: &[u8],
) -> (Vec<Vec<Vec<u8>>>, Vec<ParseError>) {
    let mut rows: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut errs: Vec<ParseError> = Vec::new();
    parse_reader_validating(
        spec,
        data,
        &mut |buf, ranges| {
            rows.push(
                ranges
                    .iter()
                    .map(|&(s, e)| buf[s..e].to_vec())
                    .collect(),
            );
        },
        &mut |e| errs.push(e),
    )
    .expect("slice reader is infallible");
    (rows, errs)
}

/// Convenience: decode the header and parse the rows of a complete table
/// held in memory. Returns the spec, healthy rows and all errors.
pub fn parse_table(data: &[u8]) -> (TableSpec, Vec<Vec<Vec<u8>>>, Vec<ParseError>) {
    match decode_header(data) {
        Ok((spec, off)) => {
            let (rows, mut errs) = parse_slice(&spec, &data[off..]);
            for e in &mut errs {
                e.offset += off as u64;
            }
            (spec, rows, errs)
        }
        Err(e) => (TableSpec::default(), Vec::new(), vec![e]),
    }
}

/// Validates one row starting at `pos`. On success returns the consumed
/// byte count (length prefix + payload + marker) and fills `ranges` with
/// the (start, end) pairs of each column, relative to `buf`.
/// On failure returns the error kind and the offset where the joint
/// check detected the inconsistency.
fn validate_row(
    spec: &TableSpec,
    max_payload: usize,
    buf: &[u8],
    pos: usize,
    ranges: &mut ColRanges,
) -> Result<usize, (ErrorKind, usize)> {
    ranges.clear();
    if pos + 4 > buf.len() {
        return Err((ErrorKind::Truncated, pos));
    }
    let payload_len =
        u32::from_le_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]) as usize;
    if payload_len > max_payload {
        return Err((ErrorKind::MarkerMismatch, pos));
    }
    let limit = pos + 4 + payload_len;
    let mend = limit + spec.marker.len();
    if mend > buf.len() {
        return Err((ErrorKind::Truncated, pos));
    }
    // Joint check 1: row-end marker must sit exactly at the declared end.
    if buf[limit..mend] != spec.marker[..] {
        return Err((ErrorKind::MarkerMismatch, limit));
    }
    // Joint check 2: columns must consume the payload exactly.
    let mut p = pos + 4;
    for (i, c) in spec.cols.iter().enumerate() {
        match *c {
            ColSpec::Fixed(w) => {
                let w = w as usize;
                if p + w > limit {
                    return Err((ErrorKind::LengthUnderflow, limit));
                }
                ranges.push((p, p + w));
                p += w;
            }
            ColSpec::Var { max, term } => {
                let scan_end = (p + max as usize + 1).min(limit);
                match find_byte(&buf[p..scan_end], term) {
                    Some(t) => {
                        ranges.push((p, p + t));
                        p += t + 1;
                    }
                    None => return Err((ErrorKind::MissingTerminator { col: i }, scan_end)),
                }
            }
        }
    }
    // Joint check 3: trailing padding must be short and uniform.
    if limit - p > spec.max_pad {
        return Err((ErrorKind::ExcessivePadding, p));
    }
    if let Some(bad) = buf[p..limit].iter().position(|&b| b != spec.pad_byte) {
        return Err((ErrorKind::InvalidPadding, p + bad));
    }
    Ok(mend - pos)
}

/// After a corrupt row at `bad_pos`, find the next plausible row start.
/// Candidate (a): the position right after the declared payload — recovers
/// rows whose marker was deleted. Candidate (b): right after the next
/// marker occurrence — recovers rows after inserted/deleted payload bytes.
fn resync(
    spec: &TableSpec,
    max_payload: usize,
    buf: &[u8],
    bad_pos: usize,
    scratch: &mut ColRanges,
) -> Option<usize> {
    if bad_pos + 4 <= buf.len() {
        let l = u32::from_le_bytes([
            buf[bad_pos],
            buf[bad_pos + 1],
            buf[bad_pos + 2],
            buf[bad_pos + 3],
        ]) as usize;
        let cand = bad_pos + 4 + l;
        if l <= max_payload
            && cand != bad_pos
            && validate_row(spec, max_payload, buf, cand, scratch).is_ok()
        {
            return Some(cand);
        }
    }
    let mut from = bad_pos + 1;
    for _ in 0..32 {
        let m = find_marker(buf, &spec.marker, from)?;
        let cand = m + spec.marker.len();
        if cand > buf.len() {
            return None;
        }
        if validate_row(spec, max_payload, buf, cand, scratch).is_ok() {
            return Some(cand);
        }
        from = m + 1;
    }
    None
}
