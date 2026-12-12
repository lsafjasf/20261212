use crate::error::write_json_string;
use std::fmt::Write as _;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Nil,
    Lit(i64),
    Add(Box<Value>),
    Label(String),
    Owner(u64),
    Blob(Vec<u8>),
    Flag(bool),
}

impl Value {
    pub fn tag(&self) -> u16 {
        match self {
            Value::Nil => 1,
            Value::Lit(_) => 2,
            Value::Add(_) => 3,
            Value::Label(_) => 4,
            Value::Owner(_) => 5,
            Value::Blob(_) => 6,
            Value::Flag(_) => 7,
        }
    }

    pub fn kind_name(&self) -> &'static str {
        match self {
            Value::Nil => "Nil",
            Value::Lit(_) => "Lit",
            Value::Add(_) => "Add",
            Value::Label(_) => "Label",
            Value::Owner(_) => "Owner",
            Value::Blob(_) => "Blob",
            Value::Flag(_) => "Flag",
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&self.tag().to_le_bytes());
        match self {
            Value::Nil => out.push(0),
            Value::Lit(value) => {
                out.push(1);
                out.extend_from_slice(&value.to_le_bytes());
            }
            Value::Add(child) => {
                out.push(1);
                out.extend_from_slice(&child.encode());
            }
            Value::Label(value) => {
                let bytes = value.as_bytes();
                out.push(1);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(bytes);
            }
            Value::Owner(value) => {
                out.push(1);
                out.extend_from_slice(&value.to_le_bytes());
            }
            Value::Blob(bytes) => {
                out.push(1);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(bytes);
            }
            Value::Flag(value) => {
                out.push(1);
                out.push(if *value { 1 } else { 0 });
            }
        }
        out
    }

    pub fn to_json_line(&self) -> String {
        let mut out = String::new();
        out.push_str("{\"kind\":");
        write_json_string(&mut out, self.kind_name());
        out.push_str(",\"value\":");
        match self {
            Value::Nil => out.push_str("null"),
            Value::Lit(value) => {
                let _ = write!(out, "{value}");
            }
            Value::Add(child) => out.push_str(&child.to_json_line()),
            Value::Label(value) => write_json_string(&mut out, value),
            Value::Owner(value) => {
                let _ = write!(out, "{value}");
            }
            Value::Blob(bytes) => {
                out.push('"');
                for byte in bytes {
                    let _ = write!(out, "{byte:02x}");
                }
                out.push('"');
            }
            Value::Flag(value) => out.push_str(if *value { "true" } else { "false" }),
        }
        out.push('}');
        out
    }
}

pub fn decode_demo_value(payload: &[u8]) -> Result<Value, String> {
    let mut pos = 0;
    let value = decode_value_at(payload, &mut pos, 0)?;
    if pos != payload.len() {
        return Err(format!("trailing bytes at {pos}: {}", payload.len()));
    }
    Ok(value)
}

fn read_u16(payload: &[u8], pos: &mut usize) -> Result<u16, String> {
    if *pos + 2 > payload.len() {
        return Err(format!("truncated u16 at {pos}"));
    }
    let value = u16::from_le_bytes([payload[*pos], payload[*pos + 1]]);
    *pos += 2;
    Ok(value)
}

fn read_u32(payload: &[u8], pos: &mut usize) -> Result<u32, String> {
    if *pos + 4 > payload.len() {
        return Err(format!("truncated u32 at {pos}"));
    }
    let value = u32::from_le_bytes([
        payload[*pos],
        payload[*pos + 1],
        payload[*pos + 2],
        payload[*pos + 3],
    ]);
    *pos += 4;
    Ok(value)
}

fn read_u64(payload: &[u8], pos: &mut usize) -> Result<u64, String> {
    if *pos + 8 > payload.len() {
        return Err(format!("truncated u64 at {pos}"));
    }
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&payload[*pos..*pos + 8]);
    *pos += 8;
    Ok(u64::from_le_bytes(bytes))
}

fn decode_value_at(payload: &[u8], pos: &mut usize, depth: usize) -> Result<Value, String> {
    if depth > 64 {
        return Err("recursive value depth exceeds 64".to_string());
    }
    let tag = read_u16(payload, pos)?;
    match tag {
        1 => {
            let presence = payload
                .get(*pos)
                .copied()
                .ok_or_else(|| "missing Nil marker".to_string())?;
            *pos += 1;
            if presence != 0 {
                return Err("Nil marker must be zero".to_string());
            }
            Ok(Value::Nil)
        }
        2 => {
            require_present(payload, pos, tag)?;
            Ok(Value::Lit(read_u64(payload, pos)? as i64))
        }
        3 => {
            require_present(payload, pos, tag)?;
            let child = decode_value_at(payload, pos, depth + 1)?;
            Ok(Value::Add(Box::new(child)))
        }
        4 => {
            require_present(payload, pos, tag)?;
            let len = read_u32(payload, pos)? as usize;
            if *pos + len > payload.len() {
                return Err("truncated Label".to_string());
            }
            let text =
                std::str::from_utf8(&payload[*pos..*pos + len]).map_err(|e| e.to_string())?;
            *pos += len;
            Ok(Value::Label(text.to_string()))
        }
        5 => {
            require_present(payload, pos, tag)?;
            Ok(Value::Owner(read_u64(payload, pos)?))
        }
        6 => {
            require_present(payload, pos, tag)?;
            let len = read_u32(payload, pos)? as usize;
            if *pos + len > payload.len() {
                return Err("truncated Blob".to_string());
            }
            let bytes = payload[*pos..*pos + len].to_vec();
            *pos += len;
            Ok(Value::Blob(bytes))
        }
        7 => {
            require_present(payload, pos, tag)?;
            let value = payload
                .get(*pos)
                .copied()
                .ok_or_else(|| "missing Flag byte".to_string())?;
            *pos += 1;
            Ok(Value::Flag(value != 0))
        }
        tag => Err(format!("unknown tag {tag}")),
    }
}

fn require_present(payload: &[u8], pos: &mut usize, tag: u16) -> Result<(), String> {
    let presence = payload
        .get(*pos)
        .copied()
        .ok_or_else(|| format!("missing presence for tag {tag}"))?;
    *pos += 1;
    if presence != 1 {
        return Err(format!("missing payload for tag {tag}"));
    }
    Ok(())
}
