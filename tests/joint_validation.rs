use bintable::*;

fn spec() -> TableSpec {
    TableSpec {
        cols: vec![
            ColSpec::Fixed(4),
            ColSpec::Var { max: 32, term: 0x1F },
            ColSpec::Fixed(2),
            ColSpec::Var { max: 16, term: 0x1F },
        ],
        pad_byte: 0x00,
        max_pad: 7,
        marker: vec![0x1E, 0x0A],
    }
}

struct Table {
    spec: TableSpec,
    data: Vec<u8>,
    rows: Vec<Vec<Vec<u8>>>,
    row_off: Vec<usize>,
    payload_len: Vec<usize>,
}

fn make_rows(n: usize) -> Vec<Vec<Vec<u8>>> {
    (0..n)
        .map(|i| {
            vec![
                format!("K{:03}", i % 1000).into_bytes(),
                format!("name-{}", i).into_bytes(),
                vec![(i % 250) as u8 + 1, (i % 90) as u8 + 1],
                format!("v{}", i * 7 % 13).into_bytes(),
            ]
        })
        .collect()
}

fn build_table(rows: Vec<Vec<Vec<u8>>>) -> Table {
    let spec = spec();
    let enc = Encoder::new(spec.clone());
    let mut data = enc.header();
    let mut row_off = Vec::new();
    let mut payload_len = Vec::new();
    for r in &rows {
        let refs: Vec<&[u8]> = r.iter().map(|c| c.as_slice()).collect();
        let bytes = enc.row(&refs);
        row_off.push(data.len());
        payload_len.push(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize);
        data.extend_from_slice(&bytes);
    }
    Table {
        spec,
        data,
        rows,
        row_off,
        payload_len,
    }
}

/// Every emitted row must equal the source row at the same index; corrupt
/// rows must be absent entirely (never misaligned).
fn assert_recovered(t: &Table, got: &[Vec<Vec<u8>>], skip: &[usize]) {
    let mut expect: Vec<&Vec<Vec<u8>>> = Vec::new();
    for (i, r) in t.rows.iter().enumerate() {
        if !skip.contains(&i) {
            expect.push(r);
        }
    }
    assert_eq!(got.len(), expect.len(), "recovered row count");
    for (g, e) in got.iter().zip(expect.iter()) {
        assert_eq!(g, *e, "misaligned or corrupted column output");
    }
}

#[test]
fn healthy_rows_fully_recovered() {
    let t = build_table(make_rows(500));
    let (_, rows, errs) = parse_table(&t.data);
    assert!(errs.is_empty(), "unexpected errors: {:?}", errs);
    assert_recovered(&t, &rows, &[]);
}

#[test]
fn missing_terminator_replace_is_pinpointed() {
    let t = build_table(make_rows(50));
    let k = 17;
    let limit = t.row_off[k] + 4 + t.payload_len[k];
    let mut data = t.data.clone();
    let term_pos = (t.row_off[k] + 4..limit)
        .rev()
        .find(|&i| data[i] == 0x1F)
        .unwrap();
    data[term_pos] = b'x';
    let (_, rows, errs) = parse_table(&data);
    assert_eq!(errs.len(), 1, "expected exactly one error: {:?}", errs);
    assert_eq!(errs[0].kind, ErrorKind::MissingTerminator { col: 3 });
    // Scan gives up at the payload limit: deterministic detection point.
    assert_eq!(errs[0].offset, limit as u64);
    assert_eq!(errs[0].row, k as u64);
    assert_recovered(&t, &rows, &[k]);
}

#[test]
fn missing_terminator_delete_is_pinpointed() {
    let t = build_table(make_rows(50));
    let k = 23;
    let limit = t.row_off[k] + 4 + t.payload_len[k];
    let term_pos = (t.row_off[k] + 4..limit)
        .rev()
        .find(|&i| t.data[i] == 0x1F)
        .unwrap();
    let mut data = t.data.clone();
    data.remove(term_pos);
    let (_, rows, errs) = parse_table(&data);
    assert_eq!(errs.len(), 1, "expected exactly one error: {:?}", errs);
    assert_eq!(errs[0].kind, ErrorKind::MarkerMismatch);
    // Marker no longer sits at the length-declared offset.
    assert_eq!(errs[0].offset, limit as u64);
    assert_recovered(&t, &rows, &[k]);
}

#[test]
fn padding_garbage_is_pinpointed() {
    let t = build_table(make_rows(50));
    let k = 9;
    let limit = t.row_off[k] + 4 + t.payload_len[k];
    // First padding byte = first byte after the last terminator.
    let g = (t.row_off[k] + 4..limit)
        .rev()
        .find(|&i| t.data[i] == 0x1F)
        .unwrap()
        + 1;
    assert_eq!(t.data[g], 0x00, "test expects padding at g");
    let mut data = t.data.clone();
    data[g] = 0xAA;
    let (_, rows, errs) = parse_table(&data);
    assert_eq!(errs.len(), 1, "expected exactly one error: {:?}", errs);
    assert_eq!(errs[0].kind, ErrorKind::InvalidPadding);
    assert_eq!(errs[0].offset, g as u64);
    assert_recovered(&t, &rows, &[k]);
}

#[test]
fn inserted_byte_cannot_crosstalk_columns() {
    let t = build_table(make_rows(50));
    let k = 31;
    // Insert one byte inside the first fixed column of row k.
    let at = t.row_off[k] + 5;
    let mut data = t.data.clone();
    data.insert(at, 0x55);
    let (_, rows, errs) = parse_table(&data);
    assert_eq!(errs.len(), 1, "expected exactly one error: {:?}", errs);
    assert_eq!(errs[0].kind, ErrorKind::MarkerMismatch);
    let limit = t.row_off[k] + 4 + t.payload_len[k];
    assert_eq!(errs[0].offset, limit as u64);
    // The corrupt row is dropped; no shifted/misaligned row is emitted.
    assert_recovered(&t, &rows, &[k]);
}

#[test]
fn missing_row_marker_recovers_next_row() {
    let t = build_table(make_rows(50));
    let k = 12;
    let limit = t.row_off[k] + 4 + t.payload_len[k];
    let mut data = t.data.clone();
    data.drain(limit..limit + 2); // delete the row-end marker
    let (_, rows, errs) = parse_table(&data);
    assert_eq!(errs.len(), 1, "expected exactly one error: {:?}", errs);
    assert_eq!(errs[0].kind, ErrorKind::MarkerMismatch);
    assert_eq!(errs[0].offset, limit as u64);
    // Row k is rejected, but row k+1 (healthy) is resynchronised and kept.
    assert_recovered(&t, &rows, &[k]);
}

#[test]
fn truncated_tail_reports_and_keeps_complete_rows() {
    let t = build_table(make_rows(40));
    let cut = t.row_off[39] + 3;
    let data = t.data[..cut].to_vec();
    let (_, rows, errs) = parse_table(&data);
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].kind, ErrorKind::Truncated);
    assert_eq!(errs[0].offset, t.row_off[39] as u64);
    assert_recovered(&t, &rows, &[39]);
}

#[test]
fn baseline_and_validating_agree_on_healthy_data() {
    let t = build_table(make_rows(200));
    let (_, hdr) = decode_header(&t.data).unwrap();
    let body = &t.data[hdr..];
    let mut vrows = 0u64;
    let mut vbytes = 0usize;
    parse_reader_validating(
        &t.spec,
        body,
        &mut |buf, ranges| {
            vrows += 1;
            for &(s, e) in ranges {
                vbytes += e - s;
            }
            let _ = buf;
        },
        &mut |e| panic!("unexpected error: {}", e),
    )
    .unwrap();
    let mut brows = 0u64;
    let mut bbytes = 0usize;
    parse_reader_baseline(
        &t.spec,
        body,
        &mut |buf, ranges| {
            brows += 1;
            for &(s, e) in ranges {
                bbytes += e - s;
            }
            let _ = buf;
        },
    )
    .unwrap();
    assert_eq!(vrows, brows);
    assert_eq!(vbytes, bbytes);
    assert_eq!(vrows, 200);
}
