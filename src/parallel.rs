use crate::crc::{crc32, crc32_combine};
use crate::dequant::{payload_bytes, Precision};
use crate::format::*;
use crate::report::{GroupSummary, Issue, IssueKind, Report};
use crate::validate::{validate_bytes_with, ValidationOptions};

#[derive(Clone, Debug)]
struct GroupPlan {
    start: usize,
    row_start: usize,
    row_end: usize,
    group_id: u32,
    precision: Precision,
    precision_code: u32,
    declared_rows: u32,
    elements_per_row: u32,
    scale: f32,
}

#[derive(Debug)]
struct Plan {
    groups: Vec<GroupPlan>,
    footer: usize,
    total_rows: u32,
}

#[derive(Debug)]
struct GroupOutcome {
    issues: Vec<Issue>,
    rows_seen: u32,
    rows_recovered: u32,
    bad_rows: u32,
}

fn try_plan(data: &[u8]) -> Option<Plan> {
    let header = parse_header(data).ok()?;
    let mut pos = HEADER_SIZE;
    let mut groups = Vec::with_capacity(header.groups as usize);
    let mut total_rows = 0u32;
    for expected_group in 0..header.groups {
        if pos + GROUP_HEADER_BYTES + SCALE_HEADER_BYTES > data.len()
            || !tag_eq(data, pos, QGRP)
            || !tag_eq(data, pos + GROUP_HEADER_BYTES, SCAL)
        {
            return None;
        }
        let group_start = pos;
        let group_id = u32_at(data, pos + GROUP_ID_OFFSET);
        let precision_code = u32_at(data, pos + GROUP_PRECISION_OFFSET);
        let precision = Precision::from_code(precision_code)?;
        let declared_rows = u32_at(data, pos + GROUP_ROWS_OFFSET);
        let elements_per_row = u32_at(data, pos + GROUP_ELEMENTS_OFFSET);
        let scale = f32_at(data, pos + GROUP_HEADER_BYTES + SCALE_VALUE_OFFSET);
        let span = u64_at(data, pos + GROUP_HEADER_BYTES + SCALE_SPAN_OFFSET);
        if group_id != expected_group
            || declared_rows == 0
            || elements_per_row != header.dimension
            || !scale.is_finite()
            || scale <= 0.0
        {
            return None;
        }
        pos += GROUP_HEADER_BYTES + SCALE_HEADER_BYTES;
        let row_start = pos;
        let mut planned_rows = 0u32;
        while pos + 4 <= data.len() && tag_eq(data, pos, QROW) {
            if pos + ROW_HEADER_BYTES > data.len() || planned_rows >= declared_rows {
                return None;
            }
            let row_id = u32_at(data, pos + ROW_ID_OFFSET);
            let elements = u32_at(data, pos + ROW_ELEMENTS_OFFSET);
            let row_code = u32_at(data, pos + ROW_PRECISION_OFFSET);
            if row_id != planned_rows || elements != elements_per_row || row_code != precision_code
            {
                return None;
            }
            let row_precision = Precision::from_code(row_code)?;
            let data_bytes = payload_bytes(row_precision, elements as usize);
            let end = pos.checked_add(ROW_HEADER_BYTES)?.checked_add(data_bytes)?;
            if end + ROW_CRC_BYTES > data.len() {
                return None;
            }
            pos = end + ROW_CRC_BYTES;
            planned_rows += 1;
        }
        if planned_rows != declared_rows || !tag_eq(data, pos, QGBN) || pos + 16 > data.len() {
            return None;
        }
        let boundary_group = u32_at(data, pos + BOUNDARY_GROUP_OFFSET);
        let boundary_rows = u32_at(data, pos + BOUNDARY_ROWS_OFFSET);
        let boundary_span = u32_at(data, pos + BOUNDARY_SPAN_OFFSET) as u64;
        let actual_span = (pos - row_start) as u64;
        if boundary_group != group_id
            || boundary_rows != declared_rows
            || boundary_span != actual_span
            || span != actual_span
        {
            return None;
        }
        let boundary = pos;
        pos += GROUP_BOUNDARY_BYTES;
        total_rows = total_rows.checked_add(declared_rows)?;
        groups.push(GroupPlan {
            start: group_start,
            row_start,
            row_end: boundary,
            group_id,
            precision,
            precision_code,
            declared_rows,
            elements_per_row,
            scale,
        });
    }
    if !tag_eq(data, pos, QEND) || pos + FOOTER_BYTES > data.len() {
        return None;
    }
    let footer_rows = u32_at(data, pos + FOOTER_ROWS_OFFSET);
    let footer_groups = u32_at(data, pos + FOOTER_GROUPS_OFFSET);
    let footer_payload = u32_at(data, pos + FOOTER_PAYLOAD_OFFSET) as usize;
    if footer_rows != total_rows
        || footer_groups != header.groups
        || footer_payload != pos - HEADER_SIZE
        || pos + FOOTER_BYTES != data.len()
    {
        return None;
    }
    Some(Plan {
        groups,
        footer: pos,
        total_rows,
    })
}

fn decode_group(
    data: &[u8],
    plan: &GroupPlan,
    output: &mut [f32],
    dimension: usize,
) -> GroupOutcome {
    let mut issues = Vec::new();
    let mut rows_seen = 0u32;
    let mut rows_recovered = 0u32;
    let mut bad_rows = 0u32;
    let mut pos = plan.row_start;
    while pos < plan.row_end {
        let row_id = u32_at(data, pos + ROW_ID_OFFSET);
        let elements = u32_at(data, pos + ROW_ELEMENTS_OFFSET);
        let precision_code = u32_at(data, pos + ROW_PRECISION_OFFSET);
        let precision = Precision::from_code(precision_code).unwrap_or(plan.precision);
        let data_bytes = payload_bytes(precision, elements as usize);
        let data_start = pos + ROW_HEADER_BYTES;
        let data_end = data_start + data_bytes;
        let checksum_end = data_end + ROW_CRC_BYTES;
        let stored_crc = u32_at(data, data_end);
        let calculated_crc = crc32(&data[pos..data_end]);
        let mut valid = precision_code == plan.precision_code && elements == plan.elements_per_row;
        if !valid {
            issues.push(
                Issue::new(
                    pos + ROW_ELEMENTS_OFFSET,
                    IssueKind::RowElementsMismatch,
                    "row does not match the planned group precision or element count",
                )
                .group(plan.group_id)
                .row(row_id),
            );
        }
        if stored_crc != calculated_crc {
            valid = false;
            issues.push(
                Issue::new(
                    data_end,
                    IssueKind::RowCrcMismatch,
                    format!("row CRC stored {stored_crc:08x}, calculated {calculated_crc:08x}"),
                )
                .group(plan.group_id)
                .row(row_id),
            );
        }
        let output_start = rows_seen as usize * dimension;
        let output_end = output_start + dimension;
        let slot = &mut output[output_start..output_end];
        if valid {
            if crate::dequant::dequantize_row_into(
                precision,
                plan.scale,
                &data[data_start..data_end],
                dimension,
                slot,
            )
            .is_ok()
            {
                rows_recovered += 1;
            } else {
                slot.fill(0.0);
            }
        } else {
            slot.fill(0.0);
            if slot.iter().any(|value| *value != 0.0) {
                bad_rows += 1;
            }
        }
        rows_seen += 1;
        pos = checksum_end;
    }
    GroupOutcome {
        issues,
        rows_seen,
        rows_recovered,
        bad_rows,
    }
}

/// Fast path for a structurally clean, checksum-complete batch. Groups are
/// validated and dequantized on independent threads, while the global CRC is
/// checked in parallel. Any structural anomaly returns `None`, allowing the
/// caller to use the sequential isolation path.
pub fn decode_into_parallel(data: &[u8], output: &mut [f32]) -> Option<Report> {
    let plan = try_plan(data)?;
    let header = parse_header(data).ok()?;
    let dimension = header.dimension as usize;
    let needed = plan.total_rows as usize * dimension;
    if needed > output.len() {
        return None;
    }
    let mut slices = Vec::with_capacity(plan.groups.len());
    let mut rest = &mut output[..needed];
    for group in &plan.groups {
        let bytes = group.declared_rows as usize * dimension;
        let (head, tail) = rest.split_at_mut(bytes);
        slices.push(head);
        rest = tail;
    }
    let mut chunks = slices.into_iter();
    let prefix_end = plan.footer + FOOTER_CRC_OFFSET;
    let crc_threads = if prefix_end >= 1 << 20 { 4 } else { 1 };
    let (outcomes, global_crc) = std::thread::scope(|scope| {
        let segment_len = prefix_end.div_ceil(crc_threads);
        let mut crc_handles = Vec::with_capacity(crc_threads);
        for segment in 0..crc_threads {
            let start = segment * segment_len;
            let end = (start + segment_len).min(prefix_end);
            if start >= end {
                break;
            }
            crc_handles.push(scope.spawn(move || (crc32(&data[start..end]), end - start)));
        }
        let mut handles = Vec::with_capacity(plan.groups.len());
        for group in &plan.groups {
            let group = group.clone();
            let chunk = chunks.next().expect("one output chunk per group");
            handles.push(scope.spawn(move || decode_group(data, &group, chunk, dimension)));
        }
        let outcomes: Vec<GroupOutcome> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        let crcs: Vec<(u32, usize)> = crc_handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        let mut global_crc = crcs[0].0;
        for &(crc, len) in &crcs[1..] {
            global_crc = crc32_combine(global_crc, crc, len as u64);
        }
        (outcomes, global_crc)
    });

    let global_crc_ok = global_crc == u32_at(data, plan.footer + FOOTER_CRC_OFFSET);
    let mut report = Report {
        global_crc_ok,
        ..Report::default()
    };
    if !report.global_crc_ok {
        report.issues.push(Issue::new(
            plan.footer + FOOTER_CRC_OFFSET,
            IssueKind::GlobalCrcMismatch,
            format!(
                "global CRC stored {:08x}, calculated {global_crc:08x}",
                u32_at(data, plan.footer + FOOTER_CRC_OFFSET)
            ),
        ));
    }
    for (group, outcome) in plan.groups.iter().zip(outcomes) {
        report.rows_seen += outcome.rows_seen;
        report.rows_recovered += outcome.rows_recovered;
        report.bad_rows_in_output += outcome.bad_rows;
        report.groups.push(GroupSummary {
            offset: group.start,
            group_id: group.group_id,
            precision_code: group.precision_code,
            declared_rows: group.declared_rows,
            elements_per_row: group.elements_per_row,
            rows_seen: outcome.rows_seen,
            rows_recovered: outcome.rows_recovered,
            issue_count: outcome.issues.len() as u32,
        });
        report.issues.extend(outcome.issues);
    }
    report.rows_rejected = report.rows_seen - report.rows_recovered;
    report.dequantized_rows = report.rows_recovered;
    report.complete = report.global_crc_ok;
    Some(report)
}

/// Parallel batch decode with a sequential fallback for truncated or
/// metadata-inconsistent blocks.
pub fn decode_bytes_parallel(data: &[u8]) -> (Report, Vec<f32>, bool) {
    let dimension = if data.len() >= HEADER_SIZE {
        u32_at(data, 20) as usize
    } else {
        0
    };
    if let Ok(header) = parse_header(data) {
        if let Some(plan) = try_plan(data) {
            let mut output = vec![0.0f32; plan.total_rows as usize * header.dimension as usize];
            if let Some(report) = decode_into_parallel(data, &mut output) {
                return (report, output, true);
            }
        }
    }
    let (report, output) = crate::validate::decode_bytes(data);
    let _ = dimension;
    (report, output, false)
}

/// Sequential entry point retained for callers that need deterministic issue
/// ordering on malformed input.
pub fn validate_sequential(data: &[u8], options: ValidationOptions) -> Report {
    validate_bytes_with(data, options, &mut |_| {})
}
