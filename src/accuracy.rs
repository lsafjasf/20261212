use crate::codec::{restore_bytes, verify_bytes, HEADER_LEN};
use crate::error::write_json_string;
use crate::generate::{container_from_payloads, demo_value, generate_container};
use crate::schema::ClosureSchema;
use std::fs;
use std::path::Path;

const SCHEMA_LEN: usize = 83;
const ROOT_PAYLOAD_START: usize = HEADER_LEN + SCHEMA_LEN + 12;

struct FaultCase {
    name: &'static str,
    code: &'static str,
    expected_offset: Option<usize>,
    expected_path: &'static str,
    actual_code: String,
    actual_offset: usize,
    actual_path: String,
    located: bool,
}

pub fn run(output: Option<&Path>) -> Result<String, String> {
    let records_checked = 4101usize;
    let legal_container = generate_container(records_checked as u32);
    let restored = restore_bytes(&legal_container)?;
    let mut restored_matches = 0usize;
    for (index, value) in restored.iter().enumerate() {
        if value == &demo_value(index) {
            restored_matches += 1;
        }
    }
    let legal_verify = verify_bytes(&legal_container);
    let legal_restore_rate = restored_matches as f64 / records_checked as f64;
    let legal_ok = restored.len() == records_checked
        && restored_matches == records_checked
        && legal_verify.ok
        && legal_verify.rejected == 0;

    let mut cases = Vec::new();
    let mut bad_payload_results = 0usize;

    let unknown_payload = vec![0x60u8, 0xea, 0x00];
    let unknown_data = container_from_payloads(&[unknown_payload]);
    let unknown_report = verify_bytes(&unknown_data);
    let unknown_diag = unknown_report
        .errors
        .iter()
        .find(|diagnostic| diagnostic.code == "unknown_tag")
        .ok_or("missing unknown_tag diagnostic")?;
    if restore_bytes(&unknown_data).is_ok() {
        bad_payload_results += 1;
    }
    cases.push(FaultCase {
        name: "unknown_top_tag",
        code: "unknown_tag",
        expected_offset: Some(ROOT_PAYLOAD_START),
        expected_path: "$.tag",
        actual_code: unknown_diag.code.clone(),
        actual_offset: unknown_diag.offset,
        actual_path: unknown_diag.path.clone(),
        located: unknown_diag.offset == ROOT_PAYLOAD_START && unknown_diag.path == "$.tag",
    });

    let missing_payload = vec![0x03u8, 0x00, 0x00];
    let missing_data = container_from_payloads(&[missing_payload]);
    let missing_report = verify_bytes(&missing_data);
    let missing_diag = missing_report
        .errors
        .iter()
        .find(|diagnostic| diagnostic.code == "missing_payload")
        .ok_or("missing missing_payload diagnostic")?;
    if restore_bytes(&missing_data).is_ok() {
        bad_payload_results += 1;
    }
    let missing_offset = ROOT_PAYLOAD_START + 2;
    cases.push(FaultCase {
        name: "missing_top_payload",
        code: "missing_payload",
        expected_offset: Some(missing_offset),
        expected_path: "$[tag=3].payload",
        actual_code: missing_diag.code.clone(),
        actual_offset: missing_diag.offset,
        actual_path: missing_diag.path.clone(),
        located: missing_diag.offset == missing_offset && missing_diag.path == "$[tag=3].payload",
    });

    let nested_unknown_payload = vec![0x03u8, 0x00, 0x01, 0x60, 0xea, 0x00];
    let nested_unknown_data = container_from_payloads(&[nested_unknown_payload]);
    let nested_unknown_report = verify_bytes(&nested_unknown_data);
    let nested_unknown = nested_unknown_report
        .errors
        .iter()
        .find(|diagnostic| diagnostic.code == "unknown_tag")
        .ok_or("missing nested unknown_tag diagnostic")?;
    if restore_bytes(&nested_unknown_data).is_ok() {
        bad_payload_results += 1;
    }
    let nested_unknown_offset = ROOT_PAYLOAD_START + 3;
    cases.push(FaultCase {
        name: "nested_unknown_tag",
        code: "unknown_tag",
        expected_offset: Some(nested_unknown_offset),
        expected_path: "$[tag=3].payload.tag",
        actual_code: nested_unknown.code.clone(),
        actual_offset: nested_unknown.offset,
        actual_path: nested_unknown.path.clone(),
        located: nested_unknown.offset == nested_unknown_offset
            && nested_unknown.path == "$[tag=3].payload.tag",
    });

    let nested_missing_payload = vec![0x03u8, 0x00, 0x01, 0x02, 0x00, 0x00];
    let nested_missing_data = container_from_payloads(&[nested_missing_payload]);
    let nested_missing_report = verify_bytes(&nested_missing_data);
    let nested_missing = nested_missing_report
        .errors
        .iter()
        .find(|diagnostic| diagnostic.code == "missing_payload")
        .ok_or("missing nested missing_payload diagnostic")?;
    if restore_bytes(&nested_missing_data).is_ok() {
        bad_payload_results += 1;
    }
    let nested_missing_offset = ROOT_PAYLOAD_START + 5;
    cases.push(FaultCase {
        name: "nested_missing_payload",
        code: "missing_payload",
        expected_offset: Some(nested_missing_offset),
        expected_path: "$[tag=3].payload[tag=2].payload",
        actual_code: nested_missing.code.clone(),
        actual_offset: nested_missing.offset,
        actual_path: nested_missing.path.clone(),
        located: nested_missing.offset == nested_missing_offset
            && nested_missing.path == "$[tag=3].payload[tag=2].payload",
    });

    let mut recursive_schema = ClosureSchema {
        root: "AliasRoot".to_string(),
        ..ClosureSchema::default()
    };
    recursive_schema
        .aliases
        .insert("AliasA".to_string(), "AliasB".to_string());
    recursive_schema
        .aliases
        .insert("AliasB".to_string(), "AliasA".to_string());
    let recursive_validation = recursive_schema.validate_closure();
    let recursive_diag = recursive_validation
        .errors
        .iter()
        .find(|diagnostic| diagnostic.code == "recursive_alias")
        .ok_or("missing recursive_alias diagnostic")?;
    cases.push(FaultCase {
        name: "recursive_alias_chain",
        code: "recursive_alias",
        expected_offset: None,
        expected_path: "$.aliases.AliasA",
        actual_code: recursive_diag.code.clone(),
        actual_offset: recursive_diag.offset,
        actual_path: recursive_diag.path.clone(),
        located: !recursive_validation.ok && recursive_diag.path == "$.aliases.AliasA",
    });

    let located_cases = cases.iter().filter(|case| case.located).count();
    let localization_accuracy = located_cases as f64 / cases.len() as f64;
    let pass = legal_ok
        && bad_payload_results == 0
        && located_cases == cases.len()
        && legal_restore_rate == 1.0
        && localization_accuracy == 1.0;

    let mut json = String::new();
    json.push_str("{\n");
    let _ = std::fmt::Write::write_fmt(
        &mut json,
        format_args!("  \"legal_object_restore_rate\": {legal_restore_rate:.6},\n"),
    );
    json.push_str(&format!(
        "  \"bad_payload_results\": {bad_payload_results},\n"
    ));
    json.push_str(&format!(
        "  \"error_localization_accuracy\": {localization_accuracy:.6},\n"
    ));
    json.push_str(&format!("  \"records_checked\": {records_checked},\n"));
    json.push_str(&format!(
        "  \"legal_records_restored\": {restored_matches},\n"
    ));
    json.push_str(&format!("  \"damaged_records\": {},\n", cases.len()));
    json.push_str("  \"errors_classified\": [\n");
    for (index, case) in cases.iter().enumerate() {
        json.push_str("    {\n");
        json.push_str("      \"name\": ");
        write_json_string(&mut json, case.name);
        json.push_str(",\n      \"code\": ");
        write_json_string(&mut json, case.code);
        json.push_str(",\n      \"actual_code\": ");
        write_json_string(&mut json, &case.actual_code);
        json.push_str(",\n      \"located\": ");
        json.push_str(if case.located { "true" } else { "false" });
        if let Some(offset) = case.expected_offset {
            json.push_str(&format!(",\n      \"expected_offset\": {offset}"));
            json.push_str(&format!(
                ",\n      \"actual_offset\": {}",
                case.actual_offset
            ));
        } else {
            json.push_str(&format!(
                ",\n      \"actual_offset\": {}",
                case.actual_offset
            ));
        }
        json.push_str(",\n      \"expected_path\": ");
        write_json_string(&mut json, case.expected_path);
        json.push_str(",\n      \"actual_path\": ");
        write_json_string(&mut json, &case.actual_path);
        json.push_str("\n    }");
        if index + 1 < cases.len() {
            json.push(',');
        }
        json.push('\n');
    }
    json.push_str("  ],\n");
    json.push_str(&format!("  \"pass\": {pass}\n"));
    json.push_str("}\n");

    if let Some(path) = output {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        fs::write(path, &json).map_err(|error| error.to_string())?;
    }

    if !pass {
        return Err("accuracy evaluation did not reach 100%".to_string());
    }
    Ok(json)
}
