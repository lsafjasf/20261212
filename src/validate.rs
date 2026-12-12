use crate::crc::{crc32, row_checksum};
use crate::dequant::{payload_bytes, row_record_bytes, Precision};
use crate::format::*;
use crate::report::{GroupSummary, Issue, IssueKind, Report, RowEvent};
use std::fs;
use std::io;
use std::path::Path;

#[derive(Clone, Copy, Debug)]
pub struct ValidationOptions {
    pub synthesize_missing_rows: bool,
    pub max_synthetic_rows: u32,
}

impl Default for ValidationOptions {
    fn default() -> Self {
        Self {
            synthesize_missing_rows: true,
            max_synthetic_rows: 1_000_000,
        }
    }
}

#[derive(Clone, Debug)]
struct GroupState {
    start: usize,
    group_id: u32,
    precision_code: u32,
    precision: Option<Precision>,
    declared_rows: u32,
    scale: f32,
    scale_valid: bool,
    scale_offset: usize,
    scale_span: u64,
    rows_seen: u32,
    rows_recovered: u32,
    region_start: usize,
    summary_index: usize,
    issue_count: u32,
}

struct Parser<'a, 's> {
    data: &'a [u8],
    header: Header,
    options: ValidationOptions,
    report: Report,
    pos: usize,
    group: Option<GroupState>,
    actual_groups: u32,
    seen_group_ids: Vec<u32>,
    sink: &'s mut dyn FnMut(&RowEvent<'a>),
}

fn issue_from_header(error: FormatError, data_len: usize) -> Issue {
    match error {
        FormatError::TooShort { need, .. } => Issue::new(
            data_len,
            IssueKind::Truncated,
            format!("input ends before the {need}-byte QVB1 header"),
        ),
        FormatError::BadMagic(got) => {
            Issue::new(0, IssueKind::BadMagic, format!("magic {got:?} is not QVB1"))
        }
        FormatError::BadVersion(v) => {
            Issue::new(4, IssueKind::BadVersion, format!("unsupported version {v}"))
        }
        FormatError::BadHeaderSize(v) => Issue::new(
            8,
            IssueKind::BadHeaderSize,
            format!("unsupported header size {v}"),
        ),
        FormatError::ZeroGroups => {
            Issue::new(12, IssueKind::ZeroGroups, "header declares zero groups")
        }
        FormatError::ZeroDimension => Issue::new(
            20,
            IssueKind::ZeroDimension,
            "header declares zero elements per row",
        ),
    }
}

pub fn validate_bytes(data: &[u8], sink: &mut dyn FnMut(&RowEvent<'_>)) -> Report {
    validate_bytes_with(data, ValidationOptions::default(), sink)
}

pub fn validate_bytes_with(
    data: &[u8],
    options: ValidationOptions,
    sink: &mut dyn FnMut(&RowEvent<'_>),
) -> Report {
    let header = match parse_header(data) {
        Ok(header) => header,
        Err(error) => {
            let issue = issue_from_header(error, data.len());
            let mut report = Report::default();
            report.issues.push(issue);
            return report;
        }
    };
    let mut parser = Parser {
        data,
        header,
        options,
        report: Report::default(),
        pos: HEADER_SIZE,
        group: None,
        actual_groups: 0,
        seen_group_ids: Vec::new(),
        sink,
    };
    parser.run();
    parser.report.rows_rejected = parser
        .report
        .rows_seen
        .saturating_sub(parser.report.rows_recovered);
    parser.report.dequantized_rows = parser.report.rows_recovered;
    parser.report
}

pub fn collect_rows(data: &[u8], sink: &mut dyn FnMut(&RowEvent<'_>)) -> Report {
    validate_bytes(data, sink)
}

pub fn validate_file(
    path: impl AsRef<Path>,
    sink: &mut dyn FnMut(&RowEvent<'_>),
) -> io::Result<(Report, Vec<u8>)> {
    let data = fs::read(path)?;
    Ok((validate_bytes(&data, sink), data))
}

pub fn decode_bytes(data: &[u8]) -> (Report, Vec<f32>) {
    let dimension = if data.len() >= HEADER_SIZE {
        u32_at(data, 20) as usize
    } else {
        0
    };
    let mut output = Vec::new();
    let mut written = 0u32;
    let mut bad_rows = 0u32;
    let mut report = validate_bytes(data, &mut |event| {
        let start = output.len();
        output.resize(start + dimension, 0.0);
        let slot = &mut output[start..];
        if event.valid && event.dequantize_into(slot) {
            written += 1;
        } else {
            slot.fill(0.0);
        }
        if !event.valid && slot.iter().any(|value| *value != 0.0) {
            bad_rows += 1;
        }
    });
    report.dequantized_rows = written;
    report.bad_rows_in_output = bad_rows;
    (report, output)
}

pub fn decode_into(data: &[u8], output: &mut [f32]) -> Report {
    let dimension = if data.len() >= HEADER_SIZE {
        u32_at(data, 20) as usize
    } else {
        0
    };
    let mut offset = 0usize;
    let mut written = 0u32;
    let mut report = validate_bytes(data, &mut |event| {
        let end = offset.saturating_add(dimension);
        if end <= output.len() {
            let slot = &mut output[offset..end];
            if event.valid && event.dequantize_into(slot) {
                written += 1;
            } else {
                slot.fill(0.0);
            }
        }
        offset = end;
    });
    report.dequantized_rows = written;
    report
}

impl<'a, 's> Parser<'a, 's> {
    fn run(&mut self) {
        let mut footer_seen = false;
        while self.pos < self.data.len() {
            let Some(tag) = tag_at(self.data, self.pos) else {
                break;
            };
            match &tag {
                b"QGRP" => {
                    if self.group.is_some() {
                        self.push_group_issue(
                            self.pos,
                            IssueKind::MissingGroupBoundary,
                            "next QGRP started before the previous QGBN boundary",
                        );
                        self.finalize_group(self.pos);
                    }
                    self.parse_group(self.pos);
                }
                b"QROW" => {
                    if self.group.is_some() {
                        self.parse_row(self.pos);
                    } else {
                        self.resynchronize(self.pos, "QROW appeared outside a group");
                    }
                }
                b"QGBN" => {
                    if self.group.is_some() {
                        self.parse_boundary(self.pos);
                    } else {
                        self.resynchronize(self.pos, "QGBN appeared outside a group");
                    }
                }
                b"QEND" => {
                    if self.group.is_some() {
                        self.finalize_group(self.pos);
                    }
                    self.synthesize_absent_groups(self.pos);
                    self.parse_footer(self.pos);
                    footer_seen = true;
                    break;
                }
                b"SCAL" => {
                    if let Some(group) = &self.group {
                        if self.pos == group.start + GROUP_HEADER_BYTES {
                            self.parse_scale(self.pos);
                            continue;
                        }
                    }
                    self.resynchronize(self.pos, "orphan SCAL record");
                }
                _ => {
                    self.resynchronize(self.pos, "unknown record tag");
                }
            }
        }
        if self.group.is_some() {
            let at = self.pos.min(self.data.len());
            self.finalize_group(at);
        }
        if !footer_seen {
            self.synthesize_absent_groups(self.data.len());
            self.report.complete = false;
            self.report.issues.push(Issue::new(
                self.data.len(),
                IssueKind::FooterTruncated,
                "QEND footer is missing or incomplete",
            ));
        }
    }

    fn push_issue(&mut self, issue: Issue) {
        if let Some(group) = &mut self.group {
            if issue.group_id == Some(group.group_id) {
                group.issue_count += 1;
            }
        }
        self.report.issues.push(issue);
    }

    fn push_group_issue(&mut self, offset: usize, kind: IssueKind, message: impl Into<String>) {
        let group_id = self.group.as_ref().map(|group| group.group_id);
        let mut issue = Issue::new(offset, kind, message);
        if let Some(group_id) = group_id {
            issue.group_id = Some(group_id);
        }
        self.push_issue(issue);
    }

    fn parse_group(&mut self, start: usize) {
        if start + GROUP_HEADER_BYTES > self.data.len() {
            self.report.issues.push(Issue::new(
                start,
                IssueKind::GroupTruncated,
                "QGRP header is truncated",
            ));
            self.synthesize_absent_groups(start);
            self.pos = self.data.len();
            return;
        }
        let group_id = u32_at(self.data, start + GROUP_ID_OFFSET);
        let precision_code = u32_at(self.data, start + GROUP_PRECISION_OFFSET);
        let declared_rows = u32_at(self.data, start + GROUP_ROWS_OFFSET);
        let elements_per_row = u32_at(self.data, start + GROUP_ELEMENTS_OFFSET);
        let precision = Precision::from_code(precision_code);

        if self.seen_group_ids.contains(&group_id) {
            self.report.issues.push(
                Issue::new(
                    start + GROUP_ID_OFFSET,
                    IssueKind::DuplicateGroup,
                    format!("group id {group_id} appears more than once"),
                )
                .group(group_id),
            );
        }
        self.seen_group_ids.push(group_id);
        if precision.is_none() {
            self.report.issues.push(
                Issue::new(
                    start + GROUP_PRECISION_OFFSET,
                    IssueKind::InvalidPrecision,
                    format!("unsupported group precision code {precision_code}"),
                )
                .group(group_id),
            );
        }
        if elements_per_row != self.header.dimension {
            self.report.issues.push(
                Issue::new(
                    start + GROUP_ELEMENTS_OFFSET,
                    IssueKind::GroupElementsMismatch,
                    format!(
                        "group declares {elements_per_row} elements per row, header declares {}",
                        self.header.dimension
                    ),
                )
                .group(group_id),
            );
        }
        if self.header.mixed_precision == 0 && self.actual_groups > 0 {
            let first_precision = self.report.groups[0].precision_code;
            if precision_code != first_precision {
                self.report.issues.push(
                    Issue::new(
                        start + GROUP_PRECISION_OFFSET,
                        IssueKind::MixedPrecisionMismatch,
                        format!(
                            "uniform block mixes precision code {precision_code} with {first_precision}"
                        ),
                    )
                    .group(group_id),
                );
            }
        }

        let summary_index = self.report.groups.len();
        self.report.groups.push(GroupSummary {
            offset: start,
            group_id,
            precision_code,
            declared_rows,
            elements_per_row,
            rows_seen: 0,
            rows_recovered: 0,
            issue_count: 0,
        });
        let issue_count = self
            .report
            .issues
            .iter()
            .filter(|issue| issue.group_id == Some(group_id))
            .count() as u32;
        self.group = Some(GroupState {
            start,
            group_id,
            precision_code,
            precision,
            declared_rows,
            scale: 1.0,
            scale_valid: false,
            scale_offset: start + GROUP_HEADER_BYTES,
            scale_span: 0,
            rows_seen: 0,
            rows_recovered: 0,
            region_start: start + GROUP_HEADER_BYTES + SCALE_HEADER_BYTES,
            summary_index,
            issue_count,
        });
        self.actual_groups += 1;
        self.parse_scale(start + GROUP_HEADER_BYTES);
    }

    fn parse_scale(&mut self, start: usize) {
        let scale_offset = start + SCALE_VALUE_OFFSET;
        if start + SCALE_HEADER_BYTES > self.data.len() {
            self.push_group_issue(start, IssueKind::GroupTruncated, "SCAL record is truncated");
            self.pos = self.data.len();
            return;
        }
        let valid_tag = tag_eq(self.data, start, SCAL);
        let scale = f32_at(self.data, scale_offset);
        let span = u64_at(self.data, start + SCALE_SPAN_OFFSET);
        if !valid_tag {
            if let Some(group) = &mut self.group {
                group.issue_count += 1;
            }
            self.report.issues.push(Issue::new(
                start,
                IssueKind::ScaleMarkerInvalid,
                "SCAL tag magic is corrupted; recovered fixed 20-byte scale record",
            ));
        }
        let scale_valid = scale.is_finite() && scale > 0.0;
        if !scale_valid {
            self.push_group_issue(
                scale_offset,
                IssueKind::ScaleValueInvalid,
                format!("scale value {scale} is not finite and positive"),
            );
        }
        if let Some(group) = &mut self.group {
            group.scale = scale;
            group.scale_valid = scale_valid;
            group.scale_span = span;
        }
        self.pos = start + SCALE_HEADER_BYTES;
    }

    fn parse_row(&mut self, start: usize) {
        if start + ROW_HEADER_BYTES > self.data.len() {
            self.push_group_issue(start, IssueKind::RowTruncated, "QROW header is truncated");
            self.emit_row(start, None, 0, None, 0, &[], false);
            self.pos = self.data.len();
            return;
        }
        let row_id = u32_at(self.data, start + ROW_ID_OFFSET);
        let element_count = u32_at(self.data, start + ROW_ELEMENTS_OFFSET);
        let precision_code = u32_at(self.data, start + ROW_PRECISION_OFFSET);
        let Some(precision) = Precision::from_code(precision_code) else {
            self.push_group_issue(
                start + ROW_PRECISION_OFFSET,
                IssueKind::InvalidPrecision,
                format!("unsupported row precision code {precision_code}"),
            );
            self.emit_row(
                start,
                Some(row_id),
                element_count,
                None,
                precision_code,
                &[],
                false,
            );
            self.resynchronize(start + ROW_HEADER_BYTES, "invalid row precision");
            return;
        };
        if element_count != self.header.dimension {
            self.push_group_issue(
                start + ROW_ELEMENTS_OFFSET,
                IssueKind::RowElementsMismatch,
                format!(
                    "row declares {element_count} elements, expected {}",
                    self.header.dimension
                ),
            );
            self.report.issues.last_mut().expect("just pushed").row_id = Some(row_id);
            self.emit_row(
                start,
                Some(row_id),
                element_count,
                Some(precision),
                precision_code,
                &[],
                false,
            );
            let expected_next = start + row_record_bytes(precision, self.header.dimension as usize);
            self.resynchronize_after_row(start, expected_next, "row element count mismatch");
            return;
        }
        let data_bytes = payload_bytes(precision, element_count as usize);
        let Some(record_end) = start
            .checked_add(ROW_HEADER_BYTES)
            .and_then(|value| value.checked_add(data_bytes))
        else {
            self.push_group_issue(
                start,
                IssueKind::RowTruncated,
                "row element count overflows the address space",
            );
            self.emit_row(
                start,
                Some(row_id),
                element_count,
                Some(precision),
                precision_code,
                &[],
                false,
            );
            self.pos = self.data.len();
            return;
        };
        let Some(checksum_end) = record_end.checked_add(ROW_CRC_BYTES) else {
            self.pos = self.data.len();
            return;
        };
        if checksum_end > self.data.len() {
            self.push_group_issue(
                start,
                IssueKind::RowTruncated,
                format!(
                    "row payload needs {data_bytes} bytes at {}, input ends at {}",
                    start + ROW_HEADER_BYTES,
                    self.data.len()
                ),
            );
            self.emit_row(
                start,
                Some(row_id),
                element_count,
                Some(precision),
                precision_code,
                &[],
                false,
            );
            self.pos = self.data.len();
            return;
        }

        let stored_crc = u32_at(self.data, record_end);
        let calculated_crc = row_checksum(self.data, start, record_end);
        let mut valid = true;
        if stored_crc != calculated_crc {
            self.push_group_issue(
                record_end,
                IssueKind::RowCrcMismatch,
                format!("row CRC stored {stored_crc:08x}, calculated {calculated_crc:08x}"),
            );
            self.report.issues.last_mut().expect("just pushed").row_id = Some(row_id);
            valid = false;
        }
        if !self.group.as_ref().is_some_and(|group| group.scale_valid) {
            valid = false;
        }
        let payload = &self.data[start + ROW_HEADER_BYTES..record_end];
        self.emit_row(
            start,
            Some(row_id),
            element_count,
            Some(precision),
            precision_code,
            payload,
            valid,
        );
        self.pos = checksum_end;
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_row(
        &mut self,
        offset: usize,
        row_id: Option<u32>,
        element_count: u32,
        precision: Option<Precision>,
        precision_code: u32,
        payload: &'a [u8],
        valid: bool,
    ) {
        let Some(group) = &mut self.group else {
            return;
        };
        let group_id = group.group_id;
        let scale_valid = group.scale_valid;
        let scale = if scale_valid { Some(group.scale) } else { None };
        let precision = precision.or(group.precision).unwrap_or(Precision::I8);
        group.rows_seen += 1;
        if valid {
            group.rows_recovered += 1;
            self.report.rows_recovered += 1;
        }
        self.report.rows_seen += 1;
        let event = RowEvent {
            offset,
            group_id,
            row_id: row_id.unwrap_or(group.rows_seen.saturating_sub(1)),
            element_count,
            precision,
            precision_code,
            scale,
            payload,
            valid,
        };
        (self.sink)(&event);
    }

    fn synthesize_missing(&mut self, at: usize) {
        let Some(group) = &self.group else {
            return;
        };
        if !self.options.synthesize_missing_rows {
            return;
        }
        let missing = group.declared_rows.saturating_sub(group.rows_seen);
        if missing == 0 {
            return;
        }
        let capped = missing.min(self.options.max_synthetic_rows);
        let group_id = group.group_id;
        let precision = group.precision.unwrap_or(Precision::I8);
        let precision_code = group.precision_code;
        let mut issue = Issue::new(
            at,
            IssueKind::RowTruncated,
            format!(
                "group declares {} rows, only {} completed; {capped} row slot(s) zero-filled",
                group.declared_rows, group.rows_seen
            ),
        )
        .group(group_id);
        self.push_issue(issue);
        for index in 0..capped {
            let row_id = self
                .group
                .as_ref()
                .map(|group| group.rows_seen + index)
                .unwrap_or(index);
            self.emit_row(
                at,
                Some(row_id),
                0,
                Some(precision),
                precision_code,
                &[],
                false,
            );
        }
        if missing > capped {
            issue = Issue::new(
                at,
                IssueKind::RowTruncated,
                format!(
                    "{} additional missing rows are not materialized",
                    missing - capped
                ),
            )
            .group(group_id);
            self.push_issue(issue);
        }
    }

    fn synthesize_absent_groups(&mut self, at: usize) {
        if !self.options.synthesize_missing_rows {
            return;
        }
        let missing_groups = self.header.groups.saturating_sub(self.actual_groups);
        if missing_groups == 0 {
            return;
        }
        let declared_sum: u32 = self
            .report
            .groups
            .iter()
            .map(|group| group.declared_rows)
            .sum();
        let remaining_rows = self.header.total_rows.saturating_sub(declared_sum);
        let rows_per_missing_group = remaining_rows / missing_groups;
        let extra_rows = remaining_rows % missing_groups;
        for missing_index in 0..missing_groups {
            let group_id = self.actual_groups;
            let declared_rows = rows_per_missing_group + u32::from(missing_index < extra_rows);
            let summary_index = self.report.groups.len();
            self.report.groups.push(GroupSummary {
                offset: at,
                group_id,
                precision_code: 0,
                declared_rows,
                elements_per_row: self.header.dimension,
                rows_seen: 0,
                rows_recovered: 0,
                issue_count: 0,
            });
            self.group = Some(GroupState {
                start: at,
                group_id,
                precision_code: 0,
                precision: None,
                declared_rows,
                scale: 1.0,
                scale_valid: false,
                scale_offset: at,
                scale_span: 0,
                rows_seen: 0,
                rows_recovered: 0,
                region_start: at,
                summary_index,
                issue_count: 0,
            });
            self.actual_groups += 1;
            self.seen_group_ids.push(group_id);
            self.push_group_issue(
                at,
                IssueKind::GroupTruncated,
                format!("group {group_id} is missing after truncation; rows are zero-filled"),
            );
            self.finalize_group(at);
        }
    }

    fn finalize_group(&mut self, at: usize) {
        self.synthesize_missing(at);
        let Some(group) = self.group.take() else {
            return;
        };
        if let Some(summary) = self.report.groups.get_mut(group.summary_index) {
            summary.rows_seen = group.rows_seen;
            summary.rows_recovered = group.rows_recovered;
            summary.issue_count = group.issue_count;
        }
    }

    fn parse_boundary(&mut self, start: usize) {
        if start + GROUP_BOUNDARY_BYTES > self.data.len() {
            self.push_group_issue(
                start,
                IssueKind::GroupTruncated,
                "QGBN boundary is truncated",
            );
            self.finalize_group(start);
            self.pos = self.data.len();
            return;
        }
        self.synthesize_missing(start);
        let boundary_group = u32_at(self.data, start + BOUNDARY_GROUP_OFFSET);
        let boundary_rows = u32_at(self.data, start + BOUNDARY_ROWS_OFFSET);
        let boundary_span = u32_at(self.data, start + BOUNDARY_SPAN_OFFSET);
        let Some(group) = &self.group else {
            self.pos = start + GROUP_BOUNDARY_BYTES;
            return;
        };
        let group_id = group.group_id;
        let actual_span = start.saturating_sub(group.region_start) as u64;
        let group_rows = group.rows_seen;
        let scale_span = group.scale_span;
        let scale_offset = group.scale_offset;
        if boundary_group != group_id {
            self.push_group_issue(
                start + BOUNDARY_GROUP_OFFSET,
                IssueKind::BoundaryGroupMismatch,
                format!("QGBN names group {boundary_group}, expected {group_id}"),
            );
        }
        if boundary_rows != group_rows {
            self.push_group_issue(
                start + BOUNDARY_ROWS_OFFSET,
                IssueKind::BoundaryRowMismatch,
                format!(
                    "QGBN declares {boundary_rows} rows, actual row count is {}",
                    group_rows
                ),
            );
        }
        if scale_span != boundary_span as u64 || scale_span != actual_span {
            self.push_group_issue(
                scale_offset + SCALE_SPAN_OFFSET,
                IssueKind::BoundarySpanMismatch,
                format!(
                    "SCAL boundary span {scale_span} != QGBN span {boundary_span} / actual row region {actual_span}"
                ),
            );
        } else if boundary_span as u64 != actual_span {
            self.push_group_issue(
                start + BOUNDARY_SPAN_OFFSET,
                IssueKind::BoundarySpanMismatch,
                format!("QGBN span {boundary_span} != actual row region {actual_span}"),
            );
        }
        self.finalize_group(start);
        self.pos = start + GROUP_BOUNDARY_BYTES;
    }

    fn parse_footer(&mut self, start: usize) {
        if start + FOOTER_BYTES > self.data.len() {
            self.report.complete = false;
            self.report.issues.push(Issue::new(
                start,
                IssueKind::FooterTruncated,
                "QEND footer is truncated",
            ));
            self.pos = self.data.len();
            return;
        }
        let total_rows = u32_at(self.data, start + FOOTER_ROWS_OFFSET);
        let total_groups = u32_at(self.data, start + FOOTER_GROUPS_OFFSET);
        let payload_bytes = u32_at(self.data, start + FOOTER_PAYLOAD_OFFSET) as usize;
        let stored_crc = u32_at(self.data, start + FOOTER_CRC_OFFSET);
        let calculated_crc = crc32(&self.data[..start + FOOTER_CRC_OFFSET]);
        let mut complete = true;
        if self.header.total_rows != self.report.rows_seen {
            complete = false;
            self.report.issues.push(Issue::new(
                16,
                IssueKind::HeaderRowsMismatch,
                format!(
                    "header declares {} rows, actual row count is {}",
                    self.header.total_rows, self.report.rows_seen
                ),
            ));
        }
        if total_rows != self.report.rows_seen {
            complete = false;
            self.report.issues.push(Issue::new(
                start + FOOTER_ROWS_OFFSET,
                IssueKind::FooterRowsMismatch,
                format!(
                    "footer declares {total_rows} rows, actual row count is {}",
                    self.report.rows_seen
                ),
            ));
        }
        if total_groups != self.actual_groups {
            complete = false;
            self.report.issues.push(Issue::new(
                start + FOOTER_GROUPS_OFFSET,
                IssueKind::FooterGroupsMismatch,
                format!(
                    "footer declares {total_groups} groups, actual group count is {}",
                    self.actual_groups
                ),
            ));
        }
        let actual_payload = start.saturating_sub(self.header.header_size as usize);
        if payload_bytes != actual_payload {
            complete = false;
            self.report.issues.push(Issue::new(
                start + FOOTER_PAYLOAD_OFFSET,
                IssueKind::FooterPayloadMismatch,
                format!(
                    "footer declares {payload_bytes} payload bytes, actual region is {actual_payload}"
                ),
            ));
        }
        self.report.global_crc_ok = stored_crc == calculated_crc;
        if !self.report.global_crc_ok {
            complete = false;
            self.report.issues.push(Issue::new(
                start + FOOTER_CRC_OFFSET,
                IssueKind::GlobalCrcMismatch,
                format!("global CRC stored {stored_crc:08x}, calculated {calculated_crc:08x}"),
            ));
        }
        self.pos = start + FOOTER_BYTES;
        if self.pos < self.data.len() {
            complete = false;
            self.report.issues.push(Issue::new(
                self.pos,
                IssueKind::TrailingBytes,
                format!(
                    "{} bytes follow the QEND footer and are ignored",
                    self.data.len() - self.pos
                ),
            ));
            self.pos = self.data.len();
        }
        self.report.complete = complete;
    }

    fn resynchronize(&mut self, from: usize, reason: &str) {
        let original = self.pos;
        let mut cursor = from.min(self.data.len());
        while cursor + 4 <= self.data.len() {
            if matches!(
                &self.data[cursor..cursor + 4],
                b"QGRP" | b"QROW" | b"QGBN" | b"QEND" | b"SCAL"
            ) {
                self.report.resynchronizations += 1;
                self.report.issues.push(Issue::new(
                    original,
                    IssueKind::Resynchronized,
                    format!("{reason}; resumed at record tag offset {cursor}"),
                ));
                self.pos = cursor;
                return;
            }
            cursor += 1;
        }
        self.report.resynchronizations += 1;
        self.report.issues.push(Issue::new(
            original,
            IssueKind::Resynchronized,
            format!("{reason}; no later QVB record tag was found"),
        ));
        self.pos = self.data.len();
    }

    fn resynchronize_after_row(&mut self, row_start: usize, expected_next: usize, reason: &str) {
        if expected_next <= self.data.len()
            && matches!(
                tag_at(self.data, expected_next),
                Some(tag) if matches!(&tag, b"QROW" | b"QGBN" | b"QGRP" | b"QEND")
            )
        {
            self.report.resynchronizations += 1;
            self.pos = expected_next;
            return;
        }
        self.resynchronize(row_start + ROW_HEADER_BYTES, reason);
    }
}
