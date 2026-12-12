use crate::codec::{HEADER_LEN, TUC_MAGIC, TUR_MAGIC};
use crate::crc::crc32_ieee;
use crate::schema::decode_demo_schema_hex;
use crate::value::Value;
use std::fs;
use std::path::Path;

pub fn demo_value(index: usize) -> Value {
    let block = index / 7;
    match index % 7 {
        0 => Value::Nil,
        1 => Value::Lit((7 * block) as i64 - 2),
        2 => Value::Add(Box::new(Value::Lit(index as i64))),
        3 => Value::Label(format!("node-{index}")),
        4 => Value::Owner((index as u64) * 17),
        5 => Value::Blob(vec![index as u8; 8]),
        _ => Value::Flag(index.is_multiple_of(2)),
    }
}

pub fn encode_frame(value: &Value) -> Vec<u8> {
    let payload = value.encode();
    let mut frame = Vec::with_capacity(12 + payload.len());
    frame.extend_from_slice(TUR_MAGIC);
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32_ieee(&payload).to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}

pub fn generate_container(record_count: u32) -> Vec<u8> {
    let schema = decode_demo_schema_hex();
    let mut body = Vec::new();
    for index in 0..record_count as usize {
        body.extend_from_slice(&encode_frame(&demo_value(index)));
    }

    let total_len = HEADER_LEN + schema.len() + body.len();
    let mut header = vec![0u8; HEADER_LEN];
    header[0..4].copy_from_slice(TUC_MAGIC);
    header[4] = 1;
    header[5..7].copy_from_slice(&(HEADER_LEN as u16).to_le_bytes());
    header[10..12].copy_from_slice(&128u16.to_le_bytes());
    header[12..16].copy_from_slice(&(schema.len() as u32).to_le_bytes());
    header[16..20].copy_from_slice(&crc32_ieee(&schema).to_le_bytes());
    header[20..24].copy_from_slice(&record_count.to_le_bytes());
    header[24..32].copy_from_slice(&(total_len as u64).to_le_bytes());

    let mut container = header;
    container.extend_from_slice(&schema);
    container.extend_from_slice(&body);
    container
}

pub fn write_container(path: &Path, record_count: u32) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    fs::write(path, generate_container(record_count))
}

pub fn container_from_payloads(payloads: &[Vec<u8>]) -> Vec<u8> {
    let schema = decode_demo_schema_hex();
    let mut body = Vec::new();
    for payload in payloads {
        body.extend_from_slice(TUR_MAGIC);
        body.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        body.extend_from_slice(&crc32_ieee(payload).to_le_bytes());
        body.extend_from_slice(payload);
    }

    let total_len = HEADER_LEN + schema.len() + body.len();
    let mut header = vec![0u8; HEADER_LEN];
    header[0..4].copy_from_slice(TUC_MAGIC);
    header[4] = 1;
    header[5..7].copy_from_slice(&(HEADER_LEN as u16).to_le_bytes());
    header[10..12].copy_from_slice(&128u16.to_le_bytes());
    header[12..16].copy_from_slice(&(schema.len() as u32).to_le_bytes());
    header[16..20].copy_from_slice(&crc32_ieee(&schema).to_le_bytes());
    header[20..24].copy_from_slice(&(payloads.len() as u32).to_le_bytes());
    header[24..32].copy_from_slice(&(total_len as u64).to_le_bytes());

    let mut container = header;
    container.extend_from_slice(&schema);
    container.extend_from_slice(&body);
    container
}
