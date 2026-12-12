use crate::dequant::Precision;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IssueKind {
    InvalidHeader,
    Truncated,
    BadMagic,
    BadVersion,
    BadHeaderSize,
    ZeroGroups,
    ZeroDimension,
    GroupTruncated,
    GroupElementsMismatch,
    GroupCountMismatch,
    DuplicateGroup,
    ScaleMarkerInvalid,
    ScaleValueInvalid,
    InvalidPrecision,
    PrecisionMismatch,
    RowCountMismatch,
    RowElementsMismatch,
    RowPrecisionMismatch,
    RowTruncated,
    RowCrcMismatch,
    RowSpanMismatch,
    MissingGroupBoundary,
    BoundaryGroupMismatch,
    BoundaryRowMismatch,
    BoundarySpanMismatch,
    GlobalCrcMismatch,
    FooterTruncated,
    FooterRowsMismatch,
    HeaderRowsMismatch,
    FooterGroupsMismatch,
    FooterPayloadMismatch,
    TrailingBytes,
    Resynchronized,
    MixedPrecisionMismatch,
}

impl IssueKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidHeader => "invalid_header",
            Self::Truncated => "truncated",
            Self::BadMagic => "bad_magic",
            Self::BadVersion => "bad_version",
            Self::BadHeaderSize => "bad_header_size",
            Self::ZeroGroups => "zero_groups",
            Self::ZeroDimension => "zero_dimension",
            Self::GroupTruncated => "group_truncated",
            Self::GroupElementsMismatch => "group_elements_mismatch",
            Self::GroupCountMismatch => "group_count_mismatch",
            Self::DuplicateGroup => "duplicate_group",
            Self::ScaleMarkerInvalid => "scale_marker_invalid",
            Self::ScaleValueInvalid => "scale_value_invalid",
            Self::InvalidPrecision => "invalid_precision",
            Self::PrecisionMismatch => "precision_mismatch",
            Self::RowCountMismatch => "row_count_mismatch",
            Self::RowElementsMismatch => "row_elements_mismatch",
            Self::RowPrecisionMismatch => "row_precision_mismatch",
            Self::RowTruncated => "row_truncated",
            Self::RowCrcMismatch => "row_crc_mismatch",
            Self::RowSpanMismatch => "row_span_mismatch",
            Self::MissingGroupBoundary => "missing_group_boundary",
            Self::BoundaryGroupMismatch => "boundary_group_mismatch",
            Self::BoundaryRowMismatch => "boundary_row_mismatch",
            Self::BoundarySpanMismatch => "boundary_span_mismatch",
            Self::GlobalCrcMismatch => "global_crc_mismatch",
            Self::FooterTruncated => "footer_truncated",
            Self::FooterRowsMismatch => "footer_rows_mismatch",
            Self::HeaderRowsMismatch => "header_rows_mismatch",
            Self::FooterGroupsMismatch => "footer_groups_mismatch",
            Self::FooterPayloadMismatch => "footer_payload_mismatch",
            Self::TrailingBytes => "trailing_bytes",
            Self::Resynchronized => "resynchronized",
            Self::MixedPrecisionMismatch => "mixed_precision_mismatch",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Issue {
    pub offset: usize,
    pub kind: IssueKind,
    pub message: String,
    pub group_id: Option<u32>,
    pub row_id: Option<u32>,
}

impl Issue {
    pub fn new(offset: usize, kind: IssueKind, message: impl Into<String>) -> Self {
        Self {
            offset,
            kind,
            message: message.into(),
            group_id: None,
            row_id: None,
        }
    }

    pub fn group(mut self, group_id: u32) -> Self {
        self.group_id = Some(group_id);
        self
    }

    pub fn row(mut self, row_id: u32) -> Self {
        self.row_id = Some(row_id);
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupSummary {
    pub offset: usize,
    pub group_id: u32,
    pub precision_code: u32,
    pub declared_rows: u32,
    pub elements_per_row: u32,
    pub rows_seen: u32,
    pub rows_recovered: u32,
    pub issue_count: u32,
}

#[derive(Clone, Debug)]
pub struct RowEvent<'a> {
    pub offset: usize,
    pub group_id: u32,
    pub row_id: u32,
    pub element_count: u32,
    pub precision: Precision,
    pub precision_code: u32,
    pub scale: Option<f32>,
    pub payload: &'a [u8],
    pub valid: bool,
}

impl RowEvent<'_> {
    #[inline]
    pub fn dequantize_into(&self, out: &mut [f32]) -> bool {
        if !self.valid {
            out.fill(0.0);
            return false;
        }
        let Some(scale) = self.scale else {
            out.fill(0.0);
            return false;
        };
        crate::dequant::dequantize_row_into(
            self.precision,
            scale,
            self.payload,
            self.element_count as usize,
            out,
        )
        .is_ok()
    }
}

#[derive(Clone, Debug, Default)]
pub struct Report {
    pub rows_seen: u32,
    pub rows_recovered: u32,
    pub rows_rejected: u32,
    pub dequantized_rows: u32,
    pub bad_rows_in_output: u32,
    pub resynchronizations: u32,
    pub groups: Vec<GroupSummary>,
    pub issues: Vec<Issue>,
    pub global_crc_ok: bool,
    pub complete: bool,
}

impl Report {
    pub fn recovery_rate(&self) -> f64 {
        if self.rows_seen == 0 {
            0.0
        } else {
            self.rows_recovered as f64 / self.rows_seen as f64
        }
    }

    pub fn issue_count(&self, group_id: u32) -> u32 {
        self.issues
            .iter()
            .filter(|issue| issue.group_id == Some(group_id))
            .count() as u32
    }

    pub fn to_json(&self, path: Option<&str>, input_len: Option<usize>) -> String {
        let mut out =
            String::with_capacity(256 + self.groups.len() * 180 + self.issues.len() * 220);
        out.push('{');
        if let Some(path) = path {
            out.push_str("\"path\":");
            json_string(&mut out, path);
            out.push(',');
        }
        if let Some(input_len) = input_len {
            out.push_str(&format!("\"input_len\":{input_len},"));
        }
        out.push_str(&format!(
            "\"rows_seen\":{},\"rows_recovered\":{},\"rows_rejected\":{},\
             \"dequantized_rows\":{},\"recovery_rate\":{:.6},\
             \"bad_rows_in_output\":{},\"resynchronizations\":{},",
            self.rows_seen,
            self.rows_recovered,
            self.rows_rejected,
            self.dequantized_rows,
            self.recovery_rate(),
            self.bad_rows_in_output,
            self.resynchronizations
        ));
        out.push_str("\"groups\":[");
        for (i, group) in self.groups.iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"offset\":{},\"group_id\":{},\"precision_code\":{},\
                 \"declared_rows\":{},\"elements_per_row\":{},\"rows_seen\":{},\
                 \"rows_recovered\":{},\"issue_count\":{}}}",
                group.offset,
                group.group_id,
                group.precision_code,
                group.declared_rows,
                group.elements_per_row,
                group.rows_seen,
                group.rows_recovered,
                group.issue_count
            ));
        }
        out.push_str("],\"issues\":[");
        for (i, issue) in self.issues.iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"offset\":{},\"kind\":\"{}\",\"message\":",
                issue.offset,
                issue.kind.as_str()
            ));
            json_string(&mut out, &issue.message);
            out.push_str(",\"group_id\":");
            match issue.group_id {
                Some(id) => out.push_str(&id.to_string()),
                None => out.push_str("null"),
            }
            out.push_str(",\"row_id\":");
            match issue.row_id {
                Some(id) => out.push_str(&id.to_string()),
                None => out.push_str("null"),
            }
            out.push('}');
        }
        out.push_str("]}\n");
        out
    }
}

fn json_string(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}
