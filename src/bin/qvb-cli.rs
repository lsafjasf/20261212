use qvb::{decode_bytes_parallel, validate_bytes};
use std::env;
use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;

fn usage() -> &'static str {
    "usage: qvb-cli validate <file> [--emit <f32.bin>] [--strict]\n\
     \x20      qvb-cli decode <file> <f32.bin>\n\
     \x20      qvb-cli check-fixtures <dir>"
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(error) => {
            eprintln!("qvb-cli: {error}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<ExitCode, Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() || args[0] == "-h" || args[0] == "--help" {
        println!("{}", usage());
        return Ok(ExitCode::SUCCESS);
    }
    match args[0].as_str() {
        "validate" => validate_command(&args[1..]),
        "decode" => decode_command(&args[1..]),
        "check-fixtures" => check_fixtures(&args[1..]),
        _ => validate_command(&args),
    }
}

fn validate_command(args: &[String]) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let mut files = Vec::new();
    let mut emit: Option<String> = None;
    let mut strict = false;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--strict" => strict = true,
            "--emit" => {
                index += 1;
                emit = Some(
                    args.get(index)
                        .ok_or("--emit needs an output path")?
                        .clone(),
                );
            }
            option if option.starts_with('-') => {
                return Err(format!("unknown option {option}").into());
            }
            file => files.push(file.to_owned()),
        }
        index += 1;
    }
    if files.is_empty() {
        return Err("validate needs at least one file".into());
    }
    let mut failed = false;
    for file in files {
        let data = fs::read(&file)?;
        let report = validate_bytes(&data, &mut |_| {});
        print!("{}", report.to_json(Some(&file), Some(data.len())));
        if strict && !report.issues.is_empty() {
            failed = true;
        }
        if let Some(path) = &emit {
            let (decoded_report, values, _) = decode_bytes_parallel(&data);
            write_f32_binary(path, &values)?;
            if decoded_report.bad_rows_in_output != 0 {
                failed = true;
            }
        }
    }
    Ok(if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

fn decode_command(args: &[String]) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let file = args.first().ok_or("decode needs an input file")?;
    let output = args.get(1).ok_or("decode needs an output path")?;
    let data = fs::read(file)?;
    let (report, values, _) = decode_bytes_parallel(&data);
    write_f32_binary(output, &values)?;
    print!("{}", report.to_json(Some(file), Some(data.len())));
    Ok(ExitCode::SUCCESS)
}

fn check_fixtures(args: &[String]) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let directory = args.first().map(String::as_str).unwrap_or("artifacts");
    let expected = [
        ("fixture.qvb", 0usize, 16u32, 100.0),
        ("sample.qvb", 0, 64, 100.0),
        ("int4.qvb", 0, 5, 100.0),
        ("fault-scale.qvb", 1, 16, 100.0),
        ("fault-span.qvb", 1, 16, 100.0),
        ("fault-precision.qvb", 1, 16, 100.0),
    ];
    let mut ok = true;
    for (name, group_issues, rows, recovery) in expected {
        let path = Path::new(directory).join(name);
        let data = fs::read(&path)?;
        let report = validate_bytes(&data, &mut |_| {});
        let matching: u32 = report.groups.iter().map(|group| group.issue_count).sum();
        let row_rate = report.recovery_rate() * 100.0;
        let this_ok = matching as usize == group_issues
            && report.rows_recovered == rows
            && (row_rate - recovery).abs() < 0.001
            && report.bad_rows_in_output == 0;
        println!(
            "{}: {} rows={}/{} recovery={:.2}% issues={}",
            name,
            if this_ok { "PASS" } else { "FAIL" },
            report.rows_recovered,
            report.rows_seen,
            row_rate,
            report.issues.len()
        );
        ok &= this_ok;
    }
    Ok(if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn write_f32_binary(path: &str, values: &[f32]) -> io::Result<()> {
    let mut file = fs::File::create(path)?;
    for value in values {
        file.write_all(&value.to_le_bytes())?;
    }
    Ok(())
}
