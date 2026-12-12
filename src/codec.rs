use crate::crc::crc32_ieee;
use crate::error::{Diagnostic, VerifyReport};
use crate::schema::ClosureSchema;
use crate::validator::validate_payload;
use crate::value::{decode_demo_value, Value};
use std::collections::BTreeSet;

pub const TUC_MAGIC: &[u8; 4] = b"TUC1";
pub const TUR_MAGIC: &[u8; 4] = b"TUR1";
pub const HEADER_LEN: usize = 48;

#[derive(Clone, Debug)]
pub struct ContainerHeader {
    pub version: u8,
    pub schema_offset: u16,
    pub schema_len: u32,
    pub schema_crc: u32,
    pub record_count: u32,
    pub file_size: u64,
}

pub fn read_u16_le(bytes: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([bytes[at], bytes[at + 1]])
}

pub fn read_u32_le(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
}

pub fn read_u64_le(bytes: &[u8], at: usize) -> u64 {
    let mut value = [0u8; 8];
    value.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(value)
}

pub fn parse_header(data: &[u8]) -> Result<ContainerHeader, String> {
    if data.len() < HEADER_LEN {
        return Err("TUC1 header is truncated".to_string());
    }
    if &data[0..4] != TUC_MAGIC {
        return Err("bad TUC1 magic".to_string());
    }

    let schema_offset = read_u16_le(data, 5);
    let schema_len = read_u32_le(data, 12);
    let schema_crc = read_u32_le(data, 16);
    let record_count = read_u32_le(data, 20);
    let file_size = read_u64_le(data, 24);

    let schema_start = schema_offset as usize;
    let schema_end = schema_start
        .checked_add(schema_len as usize)
        .ok_or("schema length overflow")?;
    if schema_end > data.len() {
        return Err("schema section extends past end of container".to_string());
    }
    if crc32_ieee(&data[schema_start..schema_end]) != schema_crc {
        return Err("schema CRC32 mismatch".to_string());
    }

    Ok(ContainerHeader {
        version: data[4],
        schema_offset,
        schema_len,
        schema_crc,
        record_count,
        file_size,
    })
}

pub fn verify_bytes(data: &[u8]) -> VerifyReport {
    verify_with_schema(data, &ClosureSchema::demo_expr())
}

pub fn verify_with_schema(data: &[u8], schema: &ClosureSchema) -> VerifyReport {
    let schema_validation = schema.validate_closure();
    let mut report = VerifyReport::new(schema.root.clone(), 0);
    report.ok = schema_validation.ok;
    report.errors.extend(schema_validation.errors);
    if !schema_validation.ok {
        report.ok = false;
        return report;
    }

    let header = match parse_header(data) {
        Ok(header) => header,
        Err(message) => {
            report
                .errors
                .push(Diagnostic::schema("container_error", 0, "$", message));
            report.ok = false;
            return report;
        }
    };

    report.declared = header.record_count as u64;
    let mut position = header.schema_offset as usize + header.schema_len as usize;
    let mut records_seen = 0usize;
    let mut rejected_indices = BTreeSet::new();
    let declared = header.record_count as usize;

    while position + 12 <= data.len() {
        let record_index = records_seen;
        let record_offset = position;

        if &data[position..position + 4] != TUR_MAGIC {
            report.errors.push(Diagnostic::record(
                "bad_frame_magic",
                position,
                record_offset,
                record_index,
                "$",
                "expected TUR1 frame marker",
            ));
            report.ok = false;
            break;
        }

        let payload_len = read_u32_le(data, position + 4) as usize;
        let stored_crc = read_u32_le(data, position + 8);
        let payload_start = position + 12;
        let payload_end = match payload_start.checked_add(payload_len) {
            Some(end) if end <= data.len() => end,
            _ => {
                report.errors.push(Diagnostic::record(
                    "truncated_frame",
                    position + 4,
                    record_offset,
                    record_index,
                    "$",
                    format!("frame payload length {payload_len} exceeds container"),
                ));
                report.ok = false;
                break;
            }
        };

        let payload = &data[payload_start..payload_end];
        if crc32_ieee(payload) != stored_crc {
            report.errors.push(Diagnostic::record(
                "bad_crc",
                position + 8,
                record_offset,
                record_index,
                "$.crc",
                "TUR1 payload CRC32 mismatch",
            ));
        }

        if let Err(fault) = validate_payload(payload) {
            report.errors.push(Diagnostic::record(
                fault.code,
                payload_start + fault.relative_offset,
                record_offset,
                record_index,
                fault.path,
                fault.message,
            ));
            rejected_indices.insert(record_index);
        }

        records_seen += 1;
        position = payload_end;
        if declared > 0 && records_seen >= declared {
            break;
        }
    }

    report.records_seen = records_seen;
    report.rejected = rejected_indices.len();
    report.accepted = records_seen.saturating_sub(report.rejected);
    report.errors.sort_by_key(|diagnostic| {
        (
            diagnostic.offset,
            diagnostic.record_index.unwrap_or(usize::MAX),
            diagnostic.path.clone(),
        )
    });
    report.ok = report.ok
        && report.rejected == 0
        && report.errors.is_empty()
        && records_seen == declared
        && position == data.len();
    report
}

pub fn restore_bytes(data: &[u8]) -> Result<Vec<Value>, String> {
    let header = parse_header(data)?;
    let mut position = header.schema_offset as usize + header.schema_len as usize;
    let mut values = Vec::with_capacity(header.record_count as usize);
    let mut index = 0usize;

    while position + 12 <= data.len() {
        if &data[position..position + 4] != TUR_MAGIC {
            return Err(format!("bad TUR1 marker at offset {position}"));
        }
        let len = read_u32_le(data, position + 4) as usize;
        let start = position + 12;
        let end = start + len;
        if end > data.len() {
            return Err(format!("truncated frame {index}"));
        }
        let value = decode_demo_value(&data[start..end])
            .map_err(|message| format!("record {index} at offset {position}: {message}"))?;
        values.push(value);
        index += 1;
        position = end;
        if header.record_count > 0 && index >= header.record_count as usize {
            break;
        }
    }

    Ok(values)
}
