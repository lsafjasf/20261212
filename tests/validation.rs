use qvb::{decode_bytes, decode_bytes_parallel, validate_bytes, IssueKind, Precision};

const FIXTURE: &[u8] = include_bytes!("../artifacts/fixture.qvb");
const SAMPLE: &[u8] = include_bytes!("../artifacts/sample.qvb");
const INT4: &[u8] = include_bytes!("../artifacts/int4.qvb");
const FAULT_SCALE: &[u8] = include_bytes!("../artifacts/fault-scale.qvb");
const FAULT_SPAN: &[u8] = include_bytes!("../artifacts/fault-span.qvb");
const FAULT_PRECISION: &[u8] = include_bytes!("../artifacts/fault-precision.qvb");

fn issue_shape(data: &[u8]) -> Vec<(usize, IssueKind)> {
    validate_bytes(data, &mut |_| {})
        .issues
        .into_iter()
        .map(|issue| (issue.offset, issue.kind))
        .collect()
}

#[test]
fn valid_fixtures_restore_every_row() {
    for (name, data, rows) in [
        ("fixture", FIXTURE, 16),
        ("sample", SAMPLE, 64),
        ("int4", INT4, 5),
    ] {
        let report = validate_bytes(data, &mut |_| {});
        assert!(report.issues.is_empty(), "{name}: {:?}", report.issues);
        assert_eq!(report.rows_seen, rows, "{name}");
        assert_eq!(report.rows_recovered, rows, "{name}");
        assert_eq!(report.recovery_rate(), 1.0, "{name}");
        assert_eq!(report.bad_rows_in_output, 0, "{name}");
        assert!(report.complete, "{name}");
    }
}

#[test]
fn fault_offsets_are_exact_and_other_rows_survive() {
    assert_eq!(
        issue_shape(FAULT_SCALE),
        vec![
            (52, IssueKind::ScaleMarkerInvalid),
            (880, IssueKind::GlobalCrcMismatch),
        ]
    );
    assert_eq!(
        issue_shape(FAULT_SPAN),
        vec![
            (60, IssueKind::BoundarySpanMismatch),
            (880, IssueKind::GlobalCrcMismatch),
        ]
    );
    assert_eq!(
        issue_shape(FAULT_PRECISION),
        vec![
            (240, IssueKind::InvalidPrecision),
            (880, IssueKind::GlobalCrcMismatch),
        ]
    );
    for data in [FAULT_SCALE, FAULT_SPAN, FAULT_PRECISION] {
        let report = validate_bytes(data, &mut |_| {});
        assert_eq!(report.rows_recovered, 16);
        assert_eq!(report.bad_rows_in_output, 0);
    }
}

#[test]
fn dequantized_values_match_the_block_precision() {
    let (_, values) = decode_bytes(FIXTURE);
    assert_eq!(&values[0..4], &[-1.0, -0.125, 0.75, -0.5]);
    assert_eq!(values[4 * 16], 200.0);
    assert_eq!(values[4 * 16 + 1], 188.0);
    assert_eq!(values[8 * 16], -2.25);
    assert_eq!(values[8 * 16 + 1], 0.375);
    let row = qvb::dequantize_row(Precision::I16, 1.0, &FIXTURE[0x120..0x140], 16).unwrap();
    assert_eq!(row[0], 200.0);
    assert_eq!(row[1], 188.0);
}

#[test]
fn corrupted_row_is_zeroed_without_touching_neighbours() {
    let mut data = FIXTURE.to_vec();
    data[0x58] ^= 1;
    let (report, values) = decode_bytes(&data);
    assert_eq!(report.rows_seen, 16);
    assert_eq!(report.rows_recovered, 15);
    assert_eq!(report.bad_rows_in_output, 0);
    assert!(values[0..16].iter().all(|value| *value == 0.0));
    assert!(values[16..32].iter().any(|value| *value != 0.0));
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.offset == 0x68 && issue.kind == IssueKind::RowCrcMismatch));
}

#[test]
fn invalid_scale_zeroes_its_group_only() {
    let mut data = FIXTURE.to_vec();
    data[0x100..0x104].copy_from_slice(&f32::NAN.to_le_bytes());
    let (report, values) = decode_bytes(&data);
    assert_eq!(report.rows_recovered, 12);
    assert_eq!(report.bad_rows_in_output, 0);
    assert!(values[0..4 * 16].iter().any(|value| *value != 0.0));
    assert!(values[4 * 16..8 * 16].iter().all(|value| *value == 0.0));
    assert!(values[8 * 16..].iter().any(|value| *value != 0.0));
    assert!(report
        .issues
        .iter()
        .any(|issue| { issue.offset == 0x100 && issue.kind == IssueKind::ScaleValueInvalid }));
}

#[test]
fn truncated_payload_leaves_zero_row_slots() {
    let cut = 0x6c + 16 + 4;
    let (report, values) = decode_bytes(&FIXTURE[..cut]);
    assert_eq!(report.rows_seen, 16);
    assert_eq!(report.rows_recovered, 1);
    assert_eq!(report.rows_rejected, 15);
    assert_eq!(report.bad_rows_in_output, 0);
    assert_eq!(values.len(), 16 * 16);
    assert!(values[0..16].iter().any(|value| *value != 0.0));
    assert!(values[16..].iter().all(|value| *value == 0.0));
    assert_eq!(
        report.issues.last().map(|issue| issue.kind),
        Some(IssueKind::FooterTruncated)
    );
}

#[test]
fn bad_row_element_count_recovers_the_next_physical_row() {
    let mut data = FIXTURE.to_vec();
    data[0x50..0x54].copy_from_slice(&15u32.to_le_bytes());
    let (report, values) = decode_bytes(&data);
    assert_eq!(report.rows_seen, 16);
    assert_eq!(report.rows_recovered, 15);
    assert!(report.resynchronizations >= 1);
    assert!(values[0..16].iter().all(|value| *value == 0.0));
    assert!(values[16..32].iter().any(|value| *value != 0.0));
    assert!(report
        .issues
        .iter()
        .any(|issue| { issue.offset == 0x50 && issue.kind == IssueKind::RowElementsMismatch }));
}

#[test]
fn parallel_fast_path_matches_sequential_output() {
    for data in [FIXTURE, SAMPLE, INT4] {
        let (parallel_report, parallel_values, used_parallel) = decode_bytes_parallel(data);
        let (sequential_report, sequential_values) = decode_bytes(data);
        assert!(used_parallel);
        assert_eq!(parallel_values, sequential_values);
        assert_eq!(
            parallel_report.rows_recovered,
            sequential_report.rows_recovered
        );
        assert_eq!(parallel_report.issues, sequential_report.issues);
        assert_eq!(parallel_report.bad_rows_in_output, 0);
        assert!(parallel_report.complete);
    }
}

#[test]
fn parallel_path_falls_back_on_metadata_faults() {
    for data in [FAULT_SCALE, FAULT_SPAN, FAULT_PRECISION] {
        let (report, values, used_parallel) = decode_bytes_parallel(data);
        assert!(!used_parallel);
        assert_eq!(report.rows_recovered, 16);
        assert_eq!(values.len(), 16 * 16);
        assert_eq!(report.bad_rows_in_output, 0);
    }
}
