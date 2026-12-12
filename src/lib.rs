//! Validated decoding for QVB1 quantized-vector blocks.
//!
//! The decoder treats each `QROW` record as the source of truth for its own
//! payload, while still checking the surrounding `QGRP`/`SCAL`/`QGBN`
//! metadata. A row whose checksum, element count, precision code, or byte
//! span is not trustworthy is written as zeros; valid rows are decoded
//! normally and counted in [`Report::rows_recovered`].

pub mod crc;
pub mod dequant;
pub mod encode;
pub mod format;
pub mod parallel;
pub mod report;
pub mod validate;

pub use dequant::{
    dequantize_baseline_into, dequantize_row, dequantize_row_into, payload_bytes, row_record_bytes,
    Precision,
};
pub use encode::encode_synthetic;
pub use format::{Header, HEADER_SIZE, MAGIC, VERSION};
pub use parallel::{decode_bytes_parallel, decode_into_parallel};
pub use report::{GroupSummary, Issue, IssueKind, Report, RowEvent};
pub use validate::{
    collect_rows, decode_bytes, decode_into, validate_bytes, validate_file, ValidationOptions,
};
