use crate::codec::{read_u32_le, read_u64_le};

#[derive(Clone, Copy, Debug)]
enum Segment {
    Root,
    Tag(u16),
    Payload,
}

#[derive(Clone, Copy, Debug)]
struct PathStack {
    parts: [Segment; 24],
    len: usize,
}

impl PathStack {
    fn root() -> Self {
        Self {
            parts: [Segment::Root; 24],
            len: 1,
        }
    }

    fn push(mut self, segment: Segment) -> Self {
        if self.len < self.parts.len() {
            self.parts[self.len] = segment;
            self.len += 1;
        }
        self
    }

    fn display(&self) -> String {
        let mut path = String::new();
        for segment in &self.parts[..self.len] {
            match segment {
                Segment::Root => path.push('$'),
                Segment::Tag(tag) => {
                    path.push_str(&format!("[tag={tag}]"));
                }
                Segment::Payload => path.push_str(".payload"),
            }
        }
        path
    }

    fn tag_field(&self) -> String {
        let mut path = self.display();
        path.push_str(".tag");
        path
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PayloadFault {
    pub code: &'static str,
    pub relative_offset: usize,
    pub path: String,
    pub message: String,
}

fn fault(
    code: &'static str,
    relative_offset: usize,
    path: &PathStack,
    message: String,
) -> PayloadFault {
    PayloadFault {
        code,
        relative_offset,
        path: path.display(),
        message,
    }
}

fn tag_fault(code: &'static str, offset: usize, path: &PathStack, message: String) -> PayloadFault {
    PayloadFault {
        code,
        relative_offset: offset,
        path: path.tag_field(),
        message,
    }
}

pub fn validate_payload(payload: &[u8]) -> Result<(), PayloadFault> {
    let mut pos = 0;
    let end = validate_expr(payload, &mut pos, PathStack::root(), 0)?;
    if end != payload.len() {
        Err(fault(
            "trailing_payload",
            end,
            &PathStack::root(),
            format!(
                "{} payload byte(s) remain after decoding",
                payload.len() - end
            ),
        ))
    } else {
        Ok(())
    }
}

fn validate_expr(
    payload: &[u8],
    pos: &mut usize,
    path: PathStack,
    depth: usize,
) -> Result<usize, PayloadFault> {
    if depth > 64 {
        return Err(fault(
            "recursive_alias",
            *pos,
            &path,
            "recursive type depth exceeds closure limit".to_string(),
        ));
    }

    if *pos + 2 > payload.len() {
        return Err(tag_fault(
            "truncated_tag",
            *pos,
            &path,
            "truncated union tag".to_string(),
        ));
    }

    let tag_pos = *pos;
    let tag = u16::from_le_bytes([payload[*pos], payload[*pos + 1]]);
    *pos += 2;

    match tag {
        1 => {
            let payload_path = path.push(Segment::Tag(tag)).push(Segment::Payload);
            if *pos >= payload.len() {
                return Err(fault(
                    "truncated_presence",
                    *pos,
                    &payload_path,
                    format!("missing presence marker for tag {tag}"),
                ));
            }
            let presence = payload[*pos];
            *pos += 1;
            if presence != 0 {
                return Err(fault(
                    "invalid_presence",
                    *pos - 1,
                    &payload_path,
                    format!("invalid Nil marker {presence}"),
                ));
            }
            Ok(*pos)
        }
        2..=7 => {
            let tag_path = path.push(Segment::Tag(tag));
            let payload_path = tag_path.push(Segment::Payload);

            if *pos >= payload.len() {
                return Err(fault(
                    "truncated_presence",
                    *pos,
                    &payload_path,
                    format!("missing presence marker for tag {tag}"),
                ));
            }
            let presence_pos = *pos;
            let presence = payload[*pos];
            *pos += 1;

            if presence == 0 {
                return Err(fault(
                    "missing_payload",
                    presence_pos,
                    &payload_path,
                    format!("missing payload for union type 0 tag {tag}"),
                ));
            }
            if presence != 1 {
                return Err(fault(
                    "invalid_presence",
                    presence_pos,
                    &payload_path,
                    format!("invalid payload presence marker {presence} for tag {tag}"),
                ));
            }

            match tag {
                2 => validate_fixed(payload, pos, 8, "I64", &payload_path),
                3 => validate_expr(payload, pos, payload_path, depth + 1),
                4 => validate_string(payload, pos, &payload_path),
                5 => validate_fixed(payload, pos, 8, "U64", &payload_path),
                6 => validate_bytes(payload, pos, &payload_path),
                7 => validate_bool(payload, pos, &payload_path),
                _ => unreachable!(),
            }
        }
        other => Err(tag_fault(
            "unknown_tag",
            tag_pos,
            &path,
            format!("unknown tag {other} in union type 0"),
        )),
    }
}

fn validate_fixed(
    payload: &[u8],
    pos: &mut usize,
    width: usize,
    type_name: &str,
    path: &PathStack,
) -> Result<usize, PayloadFault> {
    if *pos + width > payload.len() {
        return Err(fault(
            "truncated_payload",
            *pos,
            path,
            format!("truncated {type_name}"),
        ));
    }
    if width == 8 {
        let _ = read_u64_le(payload, *pos);
    }
    *pos += width;
    Ok(*pos)
}

fn validate_bool(payload: &[u8], pos: &mut usize, path: &PathStack) -> Result<usize, PayloadFault> {
    if *pos + 1 > payload.len() {
        return Err(fault(
            "truncated_payload",
            *pos,
            path,
            "truncated Bool".into(),
        ));
    }
    *pos += 1;
    Ok(*pos)
}

fn read_length(payload: &[u8], pos: &mut usize, path: &PathStack) -> Result<usize, PayloadFault> {
    if *pos + 4 > payload.len() {
        return Err(fault(
            "truncated_length",
            *pos,
            path,
            "truncated length prefix".into(),
        ));
    }
    let length = read_u32_le(payload, *pos) as usize;
    *pos += 4;
    Ok(length)
}

fn validate_string(
    payload: &[u8],
    pos: &mut usize,
    path: &PathStack,
) -> Result<usize, PayloadFault> {
    let length = read_length(payload, pos, path)?;
    let data_start = *pos;
    let data_end = data_start + length;
    if data_end > payload.len() {
        return Err(fault(
            "truncated_payload",
            data_start,
            path,
            "truncated String".into(),
        ));
    }
    if std::str::from_utf8(&payload[data_start..data_end]).is_err() {
        return Err(fault(
            "invalid_utf8",
            data_start,
            path,
            "String payload is not UTF-8".into(),
        ));
    }
    *pos = data_end;
    Ok(*pos)
}

fn validate_bytes(
    payload: &[u8],
    pos: &mut usize,
    path: &PathStack,
) -> Result<usize, PayloadFault> {
    let length = read_length(payload, pos, path)?;
    let data_start = *pos;
    let data_end = data_start + length;
    if data_end > payload.len() {
        return Err(fault(
            "truncated_payload",
            data_start,
            path,
            "truncated Bytes".into(),
        ));
    }
    *pos = data_end;
    Ok(*pos)
}
