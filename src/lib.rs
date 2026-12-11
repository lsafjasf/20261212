//! Streaming subtitle timecode index (`STI1`).
//!
//! Every record is accepted only after the record frame, interval start/end,
//! text reference and layer number agree. A rejected or truncated record is
//! skipped byte-by-byte until the next sync marker, so healthy neighbours are
//! still returned. Errors carry both the rejected record offset and the exact
//! field offset.

mod format;
mod parse;

pub use format::{
    Entry, ErrorKind, FLAG_COMMENT, FLAG_FORCED, HEADER_LEN, Header, KNOWN_FLAGS, MAGIC,
    MAX_TEXT_ENCODING, ParseError, RECORD_LEN, RECORD_MAGIC, VERSION, build_header_only,
    build_index, decode_header, encode_header, encode_record,
};
pub use parse::{
    Index, ScanStats, baseline_bytes, baseline_file, parse_bytes, parse_file, parse_reader,
    scan_reader,
};
