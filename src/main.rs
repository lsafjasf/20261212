use std::env;
use std::path::PathBuf;
use std::process::ExitCode;
use tucl::accuracy;
use tucl::bench::{run as run_benchmark, BenchOptions};
use tucl::codec::{restore_bytes, verify_bytes};
use tucl::generate::write_container;

struct CliArgs {
    input: Option<PathBuf>,
    output: Option<PathBuf>,
    records: Option<u32>,
    repeats: Option<u32>,
    json: bool,
}

impl CliArgs {
    fn parse(args: &[String]) -> Result<Self, String> {
        let mut parsed = Self {
            input: None,
            output: None,
            records: None,
            repeats: None,
            json: false,
        };

        let mut index = 0;
        while index < args.len() {
            let argument = &args[index];
            let value = |name: &str, index: &mut usize| -> Result<String, String> {
                if *index + 1 >= args.len() {
                    return Err(format!("missing value for {name}"));
                }
                *index += 1;
                Ok(args[*index].clone())
            };

            match argument.as_str() {
                "--in" => parsed.input = Some(PathBuf::from(value("--in", &mut index)?)),
                "--out" => parsed.output = Some(PathBuf::from(value("--out", &mut index)?)),
                "--records" => {
                    let text = value("--records", &mut index)?;
                    parsed.records = Some(
                        text.parse()
                            .map_err(|_| format!("invalid records: {text}"))?,
                    );
                }
                "--repeats" => {
                    let text = value("--repeats", &mut index)?;
                    parsed.repeats = Some(
                        text.parse()
                            .map_err(|_| format!("invalid repeats: {text}"))?,
                    );
                }
                "--json" => parsed.json = true,
                other => return Err(format!("unknown argument: {other}")),
            }
            index += 1;
        }
        Ok(parsed)
    }
}

fn usage() -> String {
    "Usage:\n  tucl verify --in <file.tuc> [--json]\n  tucl restore --in <file.tuc> [--out <file.jsonl>]\n  tucl gen --out <file.tuc> [--records N]\n  tucl accuracy [--out artifacts/accuracy.json]\n  tucl bench [--records N] [--repeats R] [--out artifacts/benchmark.json]\n".to_string()
}

fn run_verify(args: &CliArgs) -> ExitCode {
    let Some(input) = &args.input else {
        eprintln!("{}", usage());
        return ExitCode::from(3);
    };
    let data = match std::fs::read(input) {
        Ok(data) => data,
        Err(error) => {
            eprintln!("cannot read {}: {error}", input.display());
            return ExitCode::from(3);
        }
    };
    let report = verify_bytes(&data);
    if args.json {
        println!("{}", report.to_json());
    } else {
        println!(
            "root={} declared={} seen={} accepted={} rejected={}",
            report.root_type,
            report.declared,
            report.records_seen,
            report.accepted,
            report.rejected
        );
        for diagnostic in report.errors.iter().take(20) {
            println!(
                "{} @{} record={:?} path={} {}",
                diagnostic.code,
                diagnostic.offset,
                diagnostic.record_index,
                diagnostic.path,
                diagnostic.message
            );
        }
        if report.errors.len() > 20 {
            println!("... {} more diagnostics", report.errors.len() - 20);
        }
    }
    if report.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(2)
    }
}

fn run_restore(args: &CliArgs) -> ExitCode {
    let Some(input) = &args.input else {
        eprintln!("{}", usage());
        return ExitCode::from(3);
    };
    let data = match std::fs::read(input) {
        Ok(data) => data,
        Err(error) => {
            eprintln!("cannot read {}: {error}", input.display());
            return ExitCode::from(3);
        }
    };
    let values = match restore_bytes(&data) {
        Ok(values) => values,
        Err(error) => {
            eprintln!("restore failed: {error}");
            return ExitCode::from(2);
        }
    };
    let jsonl = values
        .iter()
        .map(|value| value.to_json_line())
        .collect::<Vec<_>>()
        .join("\n");
    if let Some(output) = &args.output {
        if let Some(parent) = output.parent() {
            if !parent.as_os_str().is_empty() {
                if let Err(error) = std::fs::create_dir_all(parent) {
                    eprintln!("cannot create output directory: {error}");
                    return ExitCode::from(3);
                }
            }
        }
        if let Err(error) = std::fs::write(output, format!("{jsonl}\n")) {
            eprintln!("cannot write {}: {error}", output.display());
            return ExitCode::from(3);
        }
    } else {
        println!("{jsonl}");
    }
    ExitCode::SUCCESS
}

fn run_gen(args: &CliArgs) -> ExitCode {
    let Some(output) = &args.output else {
        eprintln!("gen requires --out");
        eprintln!("{}", usage());
        return ExitCode::from(3);
    };
    let records = args.records.unwrap_or(100);
    if let Err(error) = write_container(output, records) {
        eprintln!("generate failed: {error}");
        return ExitCode::from(3);
    }
    println!("wrote {} records to {}", records, output.display());
    ExitCode::SUCCESS
}

fn run_accuracy(args: &CliArgs) -> ExitCode {
    let output = args
        .output
        .clone()
        .or_else(|| Some(PathBuf::from("artifacts/accuracy.json")));
    match accuracy::run(output.as_deref()) {
        Ok(json) => {
            if args.json || args.output.is_none() {
                print!("{json}");
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("accuracy failed: {error}");
            ExitCode::from(2)
        }
    }
}

fn run_bench(args: &CliArgs) -> ExitCode {
    let options = BenchOptions {
        records: args.records.unwrap_or(1_000_000),
        repeats: args.repeats.unwrap_or(5),
        output: args
            .output
            .clone()
            .or_else(|| Some(PathBuf::from("artifacts/benchmark.json"))),
    };
    match run_benchmark(options) {
        Ok(json) => {
            print!("{json}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("bench failed: {error}");
            ExitCode::from(2)
        }
    }
}

fn main() -> ExitCode {
    let arguments: Vec<String> = env::args().skip(1).collect();
    let Some(command) = arguments.first() else {
        eprint!("{}", usage());
        return ExitCode::from(3);
    };
    let args = match CliArgs::parse(&arguments[1..]) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("argument error: {error}\n{}", usage());
            return ExitCode::from(3);
        }
    };

    match command.as_str() {
        "verify" => run_verify(&args),
        "restore" => run_restore(&args),
        "gen" => run_gen(&args),
        "accuracy" => run_accuracy(&args),
        "bench" => run_bench(&args),
        other => {
            eprintln!("unknown command: {other}\n{}", usage());
            ExitCode::from(3)
        }
    }
}
