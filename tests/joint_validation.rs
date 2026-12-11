use std::collections::BTreeSet;

use subidx::{
    Entry, ErrorKind, HEADER_LEN, RECORD_LEN, baseline_bytes, build_index, encode_record,
    parse_bytes,
};

fn entries(count: usize) -> Vec<Entry> {
    (0..count)
        .map(|i| Entry {
            sequence: i as u32 + 1,
            start_ms: 1_000 + i as u32 * 2_000,
            end_ms: 1_000 + i as u32 * 2_000 + 1_500,
            text_offset: (i * 7) as u32,
            text_len: 7,
            layer: (i % 4) as u16 + 1,
            flags: if i % 5 == 0 { 1 } else { 0 },
        })
        .collect()
}

fn fixture(count: usize) -> (Vec<Entry>, Vec<u8>) {
    let original = entries(count);
    let text_len = count * 7 + 64;
    let text = vec![b'x'; text_len];
    let duration = 1_000 + count as u32 * 2_000 + 2_000;
    let data = build_index(&original, &text, duration, 4, 0);
    (original, data)
}

fn record_offset(index: usize) -> usize {
    HEADER_LEN + index * RECORD_LEN
}

fn replace_record(data: &mut [u8], index: usize, entry: &Entry) {
    let start = record_offset(index);
    data[start..start + RECORD_LEN].copy_from_slice(&encode_record(entry));
}

fn sequences(entries: &[Entry]) -> BTreeSet<u32> {
    entries.iter().map(|entry| entry.sequence).collect()
}

#[test]
fn healthy_entries_are_restored_exactly() {
    let (original, data) = fixture(1_024);
    let parsed = parse_bytes(&data).unwrap();

    assert_eq!(parsed.entries, original);
    assert!(parsed.errors.is_empty());
    assert_eq!(parsed.header.entry_count as usize, original.len());
}

#[test]
fn baseline_and_validating_agree_on_healthy_data() {
    let (_, data) = fixture(512);
    let (_, baseline) = baseline_bytes(&data).unwrap();
    let parsed = parse_bytes(&data).unwrap();
    assert_eq!(baseline, parsed.entries);
}

#[test]
fn header_guard_and_shape_are_checked() {
    let (_, mut data) = fixture(2);
    data[44] ^= 0x80;
    let error = parse_bytes(&data).unwrap_err();
    assert_eq!(error.offset, 0);
    assert_eq!(error.field_offset, 44);
    assert!(matches!(error.kind, ErrorKind::BadHeaderGuard { .. }));

    let (_, mut data) = fixture(2);
    data[3] = b'x';
    let error = parse_bytes(&data).unwrap_err();
    assert_eq!(error.field_offset, 0);
    assert!(matches!(
        error.kind,
        ErrorKind::BadHeader { field: "magic", .. }
    ));
}

#[test]
fn out_of_bounds_text_reference_never_enters_result() {
    let (original, mut data) = fixture(6);
    let start = record_offset(3);
    let mut bad = original[3];
    let total_text = parse_bytes(&data).unwrap().header.text_len;
    bad.text_offset = total_text - 2;
    bad.text_len = 7;
    replace_record(&mut data, 3, &bad);

    let parsed = parse_bytes(&data).unwrap();
    assert_eq!(sequences(&parsed.entries), BTreeSet::from([1, 2, 3, 5, 6]));
    assert_eq!(parsed.errors.len(), 1);
    let error = &parsed.errors[0];
    assert_eq!(error.offset, start as u64);
    assert_eq!(error.field_offset, (start + 18) as u64);
    assert!(matches!(error.kind, ErrorKind::TextOutOfBounds { .. }));
    for entry in &parsed.entries {
        assert!(entry.text_offset as u64 + entry.text_len as u64 <= parsed.header.text_len as u64);
    }

    let mut overflow = original[3];
    overflow.text_offset = u32::MAX;
    overflow.text_len = 2;
    replace_record(&mut data, 3, &overflow);
    let parsed = parse_bytes(&data).unwrap();
    assert_eq!(sequences(&parsed.entries), BTreeSet::from([1, 2, 3, 5, 6]));
    assert!(matches!(
        parsed.errors[0].kind,
        ErrorKind::TextOutOfBounds { .. }
    ));
}

#[test]
fn interval_layer_and_flags_are_jointly_validated() {
    let (original, mut data) = fixture(6);

    let mut bad_interval = original[1];
    bad_interval.start_ms = bad_interval.end_ms;
    replace_record(&mut data, 1, &bad_interval);

    let mut bad_layer = original[2];
    bad_layer.layer = 5;
    replace_record(&mut data, 2, &bad_layer);

    let mut bad_flags = original[3];
    bad_flags.flags = 0x8000;
    replace_record(&mut data, 3, &bad_flags);

    let parsed = parse_bytes(&data).unwrap();
    assert_eq!(sequences(&parsed.entries), BTreeSet::from([1, 5, 6]));
    assert_eq!(parsed.errors.len(), 3);

    let first = &parsed.errors[0];
    assert_eq!(first.offset, record_offset(1) as u64);
    assert_eq!(first.field_offset, (record_offset(1) + 10) as u64);
    assert!(matches!(
        first.kind,
        ErrorKind::BadInterval {
            start: 4_500,
            end: 4_500,
            ..
        }
    ));

    let second = &parsed.errors[1];
    assert_eq!(second.offset, record_offset(2) as u64);
    assert_eq!(second.field_offset, (record_offset(2) + 26) as u64);
    assert!(matches!(
        second.kind,
        ErrorKind::BadLayer {
            layer: 5,
            max_layer: 4
        }
    ));

    let third = &parsed.errors[2];
    assert_eq!(third.offset, record_offset(3) as u64);
    assert_eq!(third.field_offset, (record_offset(3) + 28) as u64);
    assert!(matches!(third.kind, ErrorKind::BadFlags { flags: 0x8000 }));
}

#[test]
fn truncated_middle_record_does_not_pollute_neighbours() {
    let (_, mut data) = fixture(5);
    let start = record_offset(3);
    data.drain(start + 20..start + 30);

    let parsed = parse_bytes(&data).unwrap();
    assert_eq!(sequences(&parsed.entries), BTreeSet::from([1, 2, 3, 5]));
    assert_eq!(parsed.errors.len(), 1);
    assert_eq!(parsed.errors[0].offset, start as u64);
    assert!(matches!(
        parsed.errors[0].kind,
        ErrorKind::BadRecordGuard { .. }
    ));
}

#[test]
fn truncated_tail_is_located_without_losing_previous_entries() {
    let (_, mut data) = fixture(5);
    let start = record_offset(4);
    data.truncate(start + 28);

    let parsed = parse_bytes(&data).unwrap();
    assert_eq!(sequences(&parsed.entries), BTreeSet::from([1, 2, 3, 4]));
    assert_eq!(parsed.errors.len(), 1);
    assert_eq!(parsed.errors[0].offset, start as u64);
    assert!(matches!(
        parsed.errors[0].kind,
        ErrorKind::TruncatedRecord { got: 28, need: 36 }
    ));
}

#[test]
fn damaged_marker_and_inserted_garbage_resynchronise() {
    let (_, mut marker_data) = fixture(5);
    let damaged = record_offset(2);
    marker_data[damaged] ^= 0xff;
    let parsed = parse_bytes(&marker_data).unwrap();
    assert_eq!(sequences(&parsed.entries), BTreeSet::from([1, 2, 4, 5]));
    assert_eq!(parsed.errors[0].offset, damaged as u64);
    assert!(matches!(
        parsed.errors[0].kind,
        ErrorKind::BadRecordMarker { .. }
    ));

    let (_, mut inserted) = fixture(5);
    let inserted_at = record_offset(3);
    inserted.splice(inserted_at..inserted_at, [0xaa; 9]);
    let parsed = parse_bytes(&inserted).unwrap();
    assert_eq!(sequences(&parsed.entries), BTreeSet::from([1, 2, 3, 4, 5]));
    assert_eq!(parsed.errors[0].offset, inserted_at as u64);
    assert!(matches!(
        parsed.errors[0].kind,
        ErrorKind::BadRecordMarker { .. }
    ));
}

#[test]
fn guard_length_and_sequence_failures_are_pinpointed() {
    let (_, mut guard_data) = fixture(5);
    let record = record_offset(2);
    guard_data[record + 22] ^= 0x01;
    let parsed = parse_bytes(&guard_data).unwrap();
    assert_eq!(sequences(&parsed.entries), BTreeSet::from([1, 2, 4, 5]));
    assert_eq!(parsed.errors[0].offset, record as u64);
    assert_eq!(parsed.errors[0].field_offset, (record + 32) as u64);
    assert!(matches!(
        parsed.errors[0].kind,
        ErrorKind::BadRecordGuard { .. }
    ));

    let (_, mut length_data) = fixture(5);
    length_data[record + 4..record + 6].copy_from_slice(&35u16.to_le_bytes());
    let parsed = parse_bytes(&length_data).unwrap();
    assert_eq!(parsed.errors[0].offset, record as u64);
    assert_eq!(parsed.errors[0].field_offset, (record + 4) as u64);
    assert!(matches!(
        parsed.errors[0].kind,
        ErrorKind::BadRecordLength { got: 35 }
    ));

    let (original, mut sequence_data) = fixture(5);
    let mut duplicate = original[2];
    duplicate.sequence = 2;
    replace_record(&mut sequence_data, 2, &duplicate);
    let parsed = parse_bytes(&sequence_data).unwrap();
    assert_eq!(sequences(&parsed.entries), BTreeSet::from([1, 2, 4, 5]));
    assert!(matches!(
        parsed.errors[0].kind,
        ErrorKind::BadSequence {
            previous: 2,
            got: 2
        }
    ));
}

fn next_random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn every_healthy_entry_survives_single_record_corruption() {
    let mut state = 0x5eed_1234_abcd_9876u64;
    for _ in 0..200 {
        let count = 24;
        let (_, mut data) = fixture(count);
        let damaged = (next_random(&mut state) as usize) % count;
        let byte = next_random(&mut state) as usize % RECORD_LEN;
        let bit = 1u8 << (next_random(&mut state) as u8 % 8);
        let offset = record_offset(damaged) + byte;
        data[offset] ^= bit;

        let parsed = parse_bytes(&data).unwrap();
        let expected: BTreeSet<u32> = (1..=count as u32)
            .filter(|sequence| *sequence != damaged as u32 + 1)
            .collect();
        assert_eq!(sequences(&parsed.entries), expected);
        assert!(!parsed.errors.is_empty());
        for entry in &parsed.entries {
            assert!(
                entry.text_offset as u64 + entry.text_len as u64 <= parsed.header.text_len as u64
            );
            assert!(entry.start_ms < entry.end_ms);
            assert!(entry.layer >= 1 && entry.layer <= parsed.header.max_layer);
        }
    }
}
