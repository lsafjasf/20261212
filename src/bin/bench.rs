use qvb::{
    decode_into_parallel, dequantize_baseline_into, encode_synthetic, payload_bytes,
    validate_bytes, Precision,
};
use std::fs;
use std::hint::black_box;
use std::process::ExitCode;
use std::time::Instant;

#[derive(Clone)]
struct Options {
    groups: u32,
    rows_per_group: u32,
    dimension: u32,
    rounds: usize,
    seed: u64,
    memory_limit_mib: f64,
    throughput_floor: f64,
    output: String,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            groups: 8,
            rows_per_group: 4096,
            dimension: 1024,
            rounds: 11,
            seed: 0x0052_2026,
            memory_limit_mib: 384.0,
            throughput_floor: 0.78,
            output: "artifacts/bench-report.json".to_owned(),
        }
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(ok) => {
            if ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(error) => {
            eprintln!("qvb-bench: {error}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<bool, Box<dyn std::error::Error>> {
    let options = parse_options()?;
    let elements = options.groups as u64 * options.rows_per_group as u64 * options.dimension as u64;
    let data = encode_synthetic(
        options.groups,
        options.rows_per_group,
        options.dimension,
        if options.groups > 1 { 1 } else { 0 },
        options.seed,
    );
    let row_count = options.groups as usize * options.rows_per_group as usize;
    let output_len = row_count * options.dimension as usize;
    let mut baseline_output = vec![0.0f32; output_len];
    let mut validated_output = vec![0.0f32; output_len];

    let baseline_rows = baseline_decode(&data, &mut baseline_output, options.dimension as usize)?;
    let dimension = options.dimension as usize;
    let (validated_rows, report) = validated_decode(&data, &mut validated_output, dimension);
    let correctness_pass = baseline_rows == row_count
        && validated_rows == row_count
        && report.rows_recovered == row_count as u32
        && report.bad_rows_in_output == 0
        && baseline_output == validated_output;
    black_box(&baseline_output);
    black_box(&validated_output);

    let mut baseline_times = Vec::with_capacity(options.rounds);
    let mut validated_times = Vec::with_capacity(options.rounds);
    let _ = baseline_decode(&data, &mut baseline_output, options.dimension as usize)?;
    let _ = validated_decode(&data, &mut validated_output, dimension);
    for _ in 0..options.rounds {
        let start = Instant::now();
        let rows = baseline_decode(&data, &mut baseline_output, options.dimension as usize)?;
        baseline_times.push(start.elapsed().as_nanos() as u64);
        if rows != row_count {
            return Err("baseline decode lost rows".into());
        }
        let start = Instant::now();
        let (rows, _) = validated_decode(&data, &mut validated_output, dimension);
        validated_times.push(start.elapsed().as_nanos() as u64);
        if rows != row_count {
            return Err("validated decode lost rows".into());
        }
    }
    black_box(&baseline_output);
    black_box(&validated_output);

    let baseline_best = *baseline_times.iter().min().unwrap_or(&0);
    let validated_best = *validated_times.iter().min().unwrap_or(&0);
    let baseline_median = median(&mut baseline_times);
    let validated_median = median(&mut validated_times);
    let ratio_best = baseline_best as f64 / validated_best.max(1) as f64;
    let ratio_median = baseline_median as f64 / validated_median.max(1) as f64;
    let performance_ok =
        ratio_best >= options.throughput_floor && ratio_median >= options.throughput_floor;
    let peak_rss_mib = peak_rss_mib();
    let memory_ok = peak_rss_mib <= options.memory_limit_mib;
    let ok = correctness_pass && performance_ok && memory_ok;

    if std::env::var_os("QVB_PROFILE").is_some() {
        let mut crc_best = u128::MAX;
        let mut parse_best = u128::MAX;
        for _ in 0..options.rounds {
            let start = Instant::now();
            let value = qvb::crc::crc32(&data);
            crc_best = crc_best.min(start.elapsed().as_nanos());
            black_box(value);
            let start = Instant::now();
            let value = validate_bytes(&data, &mut |_| {});
            parse_best = parse_best.min(start.elapsed().as_nanos());
            black_box(value);
        }
        eprintln!(
            "profile: crc_best={:.3}ms validate_no_sink={:.3}ms",
            crc_best as f64 / 1e6,
            parse_best as f64 / 1e6
        );
    }

    let json = format!(
        "{{\n  \"ok\": {ok},\n  \"workload\": {{\"groups\": {}, \"rows_per_group\": {}, \
         \"dimension\": {}, \"elements\": {elements}, \"block_bytes\": {}, \"rounds\": {}}},\n  \
         \"correctness\": \"{}\",\n  \"baseline_best_ns\": {baseline_best},\n  \
         \"validated_best_ns\": {validated_best},\n  \"baseline_median_ns\": {baseline_median},\n  \
         \"validated_median_ns\": {validated_median},\n  \"ratio_median\": {ratio_median:.6},\n  \
         \"ratio_best\": {ratio_best:.6},\n  \"throughput_floor\": {:.2},\n  \
         \"peak_rss_mib\": {peak_rss_mib:.3},\n  \"memory_limit_mib\": {:.1},\n  \
         \"memory_ok\": {memory_ok},\n  \"performance_ok\": {performance_ok}\n}}\n",
        options.groups,
        options.rows_per_group,
        options.dimension,
        data.len(),
        options.rounds,
        if correctness_pass { "PASS" } else { "FAIL" },
        options.throughput_floor,
        options.memory_limit_mib,
    );
    if let Some(parent) = std::path::Path::new(&options.output).parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&options.output, &json)?;
    println!(
        "qvb-bench: {} elements={} block={} rows={} baseline_best={}ms validated_best={}ms ratio={:.3} rss={:.1}MiB",
        if ok { "PASS" } else { "FAIL" },
        elements,
        data.len(),
        row_count,
        baseline_best as f64 / 1e6,
        validated_best as f64 / 1e6,
        ratio_median,
        peak_rss_mib
    );
    println!("wrote {}", options.output);
    Ok(ok)
}

fn baseline_decode(
    data: &[u8],
    output: &mut [f32],
    dimension: usize,
) -> Result<usize, Box<dyn std::error::Error>> {
    let mut pos = 32usize;
    let groups = u32::from_le_bytes(data[12..16].try_into()?) as usize;
    let mut written = 0usize;
    for _ in 0..groups {
        if &data[pos..pos + 4] != b"QGRP" || &data[pos + 20..pos + 24] != b"SCAL" {
            return Err("baseline decoder lost group framing".into());
        }
        let scale = f32::from_le_bytes(data[pos + 24..pos + 28].try_into()?);
        pos += 40;
        loop {
            match &data[pos..pos + 4] {
                b"QROW" => {
                    let count = u32::from_le_bytes(data[pos + 8..pos + 12].try_into()?) as usize;
                    let code = u32::from_le_bytes(data[pos + 12..pos + 16].try_into()?);
                    let precision =
                        Precision::from_code(code).ok_or("baseline saw invalid precision")?;
                    let data_start = pos + 16;
                    let data_end = data_start + payload_bytes(precision, count);
                    let output_start = written * dimension;
                    let output_end = output_start + dimension;
                    if output_end > output.len() || data_end + 4 > data.len() {
                        return Err("baseline decode ran past a buffer".into());
                    }
                    dequantize_baseline_into(
                        precision,
                        scale,
                        &data[data_start..data_end],
                        dimension,
                        &mut output[output_start..output_end],
                    )?;
                    written += 1;
                    pos = data_end + 4;
                }
                b"QGBN" => {
                    pos += 16;
                    break;
                }
                _ => return Err("baseline decoder lost row framing".into()),
            }
        }
    }
    Ok(written)
}

fn validated_decode(data: &[u8], output: &mut [f32], dimension: usize) -> (usize, qvb::Report) {
    if let Some(report) = decode_into_parallel(data, output) {
        return (report.rows_seen as usize, report);
    }
    let mut written = 0usize;
    let report = validate_bytes(data, &mut |event| {
        let start = written * dimension;
        let end = start + dimension;
        if end <= output.len() {
            event.dequantize_into(&mut output[start..end]);
        }
        written += 1;
    });
    (written, report)
}

fn parse_options() -> Result<Options, Box<dyn std::error::Error>> {
    let mut options = Options::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--quick" => {
                options.groups = 8;
                options.rows_per_group = 1024;
                options.dimension = 512;
                options.rounds = 5;
            }
            "--groups" => options.groups = next_u32(&args, &mut index, "--groups")?,
            "--rows-per-group" => {
                options.rows_per_group = next_u32(&args, &mut index, "--rows-per-group")?
            }
            "--dimension" => options.dimension = next_u32(&args, &mut index, "--dimension")?,
            "--rounds" => options.rounds = next_u32(&args, &mut index, "--rounds")? as usize,
            "--seed" => options.seed = next_u64(&args, &mut index, "--seed")?,
            "--memory-limit-mib" => {
                options.memory_limit_mib = next_f64(&args, &mut index, "--memory-limit-mib")?
            }
            "--throughput-floor" => {
                options.throughput_floor = next_f64(&args, &mut index, "--throughput-floor")?
            }
            "--output" => {
                index += 1;
                options.output = args.get(index).ok_or("--output needs a path")?.to_owned();
            }
            "-h" | "--help" => {
                println!(
                    "usage: qvb-bench [--quick] [--groups N] [--rows-per-group N] \
                     [--dimension N] [--rounds N] [--seed N] [--output PATH]"
                );
            }
            other => return Err(format!("unknown option {other}").into()),
        }
        index += 1;
    }
    if options.rounds == 0 {
        return Err("--rounds must be positive".into());
    }
    Ok(options)
}

fn next_u32(
    args: &[String],
    index: &mut usize,
    name: &str,
) -> Result<u32, Box<dyn std::error::Error>> {
    *index += 1;
    Ok(args
        .get(*index)
        .ok_or(format!("{name} needs a value"))?
        .parse()?)
}

fn next_u64(
    args: &[String],
    index: &mut usize,
    name: &str,
) -> Result<u64, Box<dyn std::error::Error>> {
    *index += 1;
    Ok(args
        .get(*index)
        .ok_or(format!("{name} needs a value"))?
        .parse()?)
}

fn next_f64(
    args: &[String],
    index: &mut usize,
    name: &str,
) -> Result<f64, Box<dyn std::error::Error>> {
    *index += 1;
    Ok(args
        .get(*index)
        .ok_or(format!("{name} needs a value"))?
        .parse()?)
}

fn median(values: &mut [u64]) -> u64 {
    if values.is_empty() {
        return 0;
    }
    values.sort_unstable();
    values[values.len() / 2]
}

fn peak_rss_mib() -> f64 {
    let Ok(status) = fs::read_to_string("/proc/self/status") else {
        return 0.0;
    };
    for line in status.lines() {
        if let Some(value) = line.strip_prefix("VmHWM:") {
            if let Some(kib) = value.split_whitespace().next() {
                if let Ok(kib) = kib.parse::<f64>() {
                    return kib / 1024.0;
                }
            }
        }
    }
    0.0
}
