use tucl::codec::{restore_bytes, verify_bytes, verify_with_schema};
use tucl::generate::{container_from_payloads, demo_value, generate_container};
use tucl::schema::ClosureSchema;

const SCHEMA_LEN: usize = 83;
const PAYLOAD_START: usize = 48 + SCHEMA_LEN + 12;

#[test]
fn demo_closure_accepts_recursive_union_reference() {
    let validation = ClosureSchema::demo_expr().validate_closure();
    assert!(validation.ok, "{:?}", validation.errors);
    assert!(
        ClosureSchema::demo_expr()
            .unions
            .get("Expr")
            .unwrap()
            .variants
            .get(&3)
            .unwrap()
            .payload
            .as_deref()
            == Some("Expr")
    );
}

#[test]
fn recursive_alias_cycle_is_classified() {
    let mut schema = ClosureSchema {
        root: "Root".to_string(),
        ..ClosureSchema::default()
    };
    schema
        .aliases
        .insert("AliasA".to_string(), "AliasB".to_string());
    schema
        .aliases
        .insert("AliasB".to_string(), "AliasA".to_string());

    let validation = schema.validate_closure();
    assert!(!validation.ok);
    let error = validation
        .errors
        .iter()
        .find(|error| error.code == "recursive_alias")
        .expect("recursive alias diagnostic");
    assert_eq!(error.path, "$.aliases.AliasA");
    assert!(error.message.contains("AliasA -> AliasB -> AliasA"));
}

#[test]
fn recursive_alias_prevents_record_output() {
    let data = generate_container(16);
    let mut schema = ClosureSchema {
        root: "AliasRoot".to_string(),
        ..ClosureSchema::default()
    };
    schema
        .aliases
        .insert("AliasA".to_string(), "AliasB".to_string());
    schema
        .aliases
        .insert("AliasB".to_string(), "AliasA".to_string());

    let report = verify_with_schema(&data, &schema);
    assert!(!report.ok);
    assert_eq!(report.records_seen, 0);
    assert!(report.errors.iter().any(|e| e.code == "recursive_alias"));
}

#[test]
fn generated_container_restores_all_objects() {
    let count = 257u32;
    let data = generate_container(count);
    let report = verify_bytes(&data);
    assert!(report.ok, "{:#?}", report.errors);
    assert_eq!(report.records_seen, count as usize);
    assert_eq!(report.accepted, count as usize);

    let values = restore_bytes(&data).expect("restore generated container");
    assert_eq!(values.len(), count as usize);
    for (index, value) in values.iter().enumerate() {
        assert_eq!(value, &demo_value(index));
    }
}

#[test]
fn unknown_tag_uses_tag_offset_and_json_path() {
    let data = container_from_payloads(&[vec![0x60, 0xea, 0x00]]);
    let report = verify_bytes(&data);
    assert!(!report.ok);
    assert_eq!(report.rejected, 1);
    let error = &report.errors[0];
    assert_eq!(error.code, "unknown_tag");
    assert_eq!(error.offset, PAYLOAD_START);
    assert_eq!(error.record_offset, Some(PAYLOAD_START - 12));
    assert_eq!(error.record_index, Some(0));
    assert_eq!(error.path, "$.tag");
    assert_eq!(error.message, "unknown tag 60000 in union type 0");
}

#[test]
fn missing_payload_uses_presence_offset_and_variant_path() {
    let data = container_from_payloads(&[vec![0x03, 0x00, 0x00]]);
    let report = verify_bytes(&data);
    assert!(!report.ok);
    let error = &report.errors[0];
    assert_eq!(error.code, "missing_payload");
    assert_eq!(error.offset, PAYLOAD_START + 2);
    assert_eq!(error.path, "$[tag=3].payload");
    assert_eq!(error.message, "missing payload for union type 0 tag 3");
    assert!(restore_bytes(&data).is_err());
}

#[test]
fn nested_unknown_and_missing_paths_are_precise() {
    let unknown = container_from_payloads(&[vec![0x03, 0x00, 0x01, 0x60, 0xea, 0x00]]);
    let report = verify_bytes(&unknown);
    let error = report
        .errors
        .iter()
        .find(|e| e.code == "unknown_tag")
        .unwrap();
    assert_eq!(error.offset, PAYLOAD_START + 3);
    assert_eq!(error.path, "$[tag=3].payload.tag");

    let missing = container_from_payloads(&[vec![0x03, 0x00, 0x01, 0x02, 0x00, 0x00]]);
    let report = verify_bytes(&missing);
    let error = report
        .errors
        .iter()
        .find(|e| e.code == "missing_payload")
        .unwrap();
    assert_eq!(error.offset, PAYLOAD_START + 5);
    assert_eq!(error.path, "$[tag=3].payload[tag=2].payload");
}

#[test]
fn provided_sample_and_corrupt_artifacts_match_golden_expectations() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("artifacts");
    let sample = root.join("sample.tuc");
    if sample.exists() {
        let data = std::fs::read(&sample).unwrap();
        let report = verify_bytes(&data);
        assert!(report.ok, "{:#?}", report.errors.first());
        assert_eq!(report.declared, 20_000);
        assert_eq!(report.accepted, 20_000);
        assert_eq!(restore_bytes(&data).unwrap().len(), 20_000);
    }

    let corrupt = root.join("corrupt.tuc");
    if corrupt.exists() {
        let data = std::fs::read(&corrupt).unwrap();
        let report = verify_bytes(&data);
        assert_eq!(report.declared, 20_000);
        assert_eq!(report.records_seen, 20_000);
        assert_eq!(report.accepted, 19_844);
        assert_eq!(report.rejected, 156);
        assert_eq!(report.errors.len(), 156);
        assert_eq!(
            report
                .errors
                .iter()
                .filter(|e| e.code == "unknown_tag")
                .count(),
            78
        );
        assert_eq!(
            report
                .errors
                .iter()
                .filter(|e| e.code == "missing_payload")
                .count(),
            78
        );
        assert_eq!(report.errors[0].offset, 1078);
        assert_eq!(report.errors[0].record_offset, Some(1066));
        assert_eq!(report.errors[0].record_index, Some(42));
    }
}
