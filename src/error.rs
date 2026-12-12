use std::fmt::Write as _;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Diagnostic {
    pub code: String,
    pub offset: usize,
    pub record_offset: Option<usize>,
    pub record_index: Option<usize>,
    pub path: String,
    pub message: String,
}

impl Diagnostic {
    pub fn record(
        code: impl Into<String>,
        offset: usize,
        record_offset: usize,
        record_index: usize,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            offset,
            record_offset: Some(record_offset),
            record_index: Some(record_index),
            path: path.into(),
            message: message.into(),
        }
    }

    pub fn schema(
        code: impl Into<String>,
        offset: usize,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            offset,
            record_offset: None,
            record_index: None,
            path: path.into(),
            message: message.into(),
        }
    }

    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(256);
        out.push_str("{\"code\":");
        write_json_string(&mut out, &self.code);
        out.push_str(",\"offset\":");
        let _ = write!(out, "{}", self.offset);
        out.push_str(",\"record_offset\":");
        match self.record_offset {
            Some(value) => {
                let _ = write!(out, "{value}");
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"record_index\":");
        match self.record_index {
            Some(value) => {
                let _ = write!(out, "{value}");
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"path\":");
        write_json_string(&mut out, &self.path);
        out.push_str(",\"message\":");
        write_json_string(&mut out, &self.message);
        out.push('}');
        out
    }
}

pub fn write_json_string(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[derive(Clone, Debug, Default)]
pub struct VerifyReport {
    pub ok: bool,
    pub root_type: String,
    pub declared: u64,
    pub records_seen: usize,
    pub accepted: usize,
    pub rejected: usize,
    pub errors: Vec<Diagnostic>,
}

impl VerifyReport {
    pub fn new(root_type: impl Into<String>, declared: u64) -> Self {
        Self {
            root_type: root_type.into(),
            declared,
            ..Self::default()
        }
    }

    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(self.errors.len() * 192 + 128);
        out.push_str("{\"ok\":");
        out.push_str(if self.ok { "true" } else { "false" });
        out.push_str(",\"root_type\":");
        write_json_string(&mut out, &self.root_type);
        let _ = write!(out, ",\"declared\":{}", self.declared);
        let _ = write!(out, ",\"records_seen\":{}", self.records_seen);
        let _ = write!(out, ",\"accepted\":{}", self.accepted);
        let _ = write!(out, ",\"rejected\":{}", self.rejected);
        out.push_str(",\"errors\":[");
        for (index, diagnostic) in self.errors.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(&diagnostic.to_json());
        }
        out.push_str("]}");
        out
    }
}
