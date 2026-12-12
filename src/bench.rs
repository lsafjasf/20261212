use crate::codec::{parse_header, read_u32_le, verify_bytes};
use crate::crc::crc32_ieee;
use crate::generate::generate_container;
use crate::value::decode_demo_value;
use std::fs;
use std::path::Path;
use std::time::Instant;

pub struct BenchOptions {
    pub records: u32,
    pub repeats: u32,
    pub output: Option<std::path::PathBuf>,
}

fn baseline_decode_objects(data: &[u8]) -> usize {
    let header = parse_header(data).expect("benchmark container header");
    let mut position = header.schema_offset as usize + header.schema_len as usize;
    let mut count = 0usize;

    while position + 12 <= data.len() {
        assert_eq!(&data[position..position + 4], b"TUR1");
        let payload_len = read_u32_le(data, position + 4) as usize;
        let stored_crc = read_u32_le(data, position + 8);
        let payload_start = position + 12;
        let payload_end = payload_start + payload_len;
        assert!(payload_end <= data.len());
        assert_eq!(crc32_ieee(&data[payload_start..payload_end]), stored_crc);
        let value = decode_demo_value(&data[payload_start..payload_end])
            .expect("baseline decoder accepts benchmark record");
        drop(value);
        count += 1;
        position = payload_end;
        if header.record_count > 0 && count >= header.record_count as usize {
            break;
        }
    }
    count
}

fn peak_rss_mib() -> f64 {
    let Ok(status) = fs::read_to_string("/proc/self/status") else {
        return 0.0;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            if let Some(kb_text) = rest.split_whitespace().next() {
                if let Ok(kb) = kb_text.parse::<u64>() {
                    return kb as f64 / 1024.0;
                }
            }
        }
    }
    0.0
}

fn stats(times: &[u128]) -> (u128, u128) {
    let best = *times.iter().min().unwrap_or(&0);
    let mean = times.iter().sum::<u128>() / times.len().max(1) as u128;
    (best, mean)
}

pub fn run(options: BenchOptions) -> Result<String, String> {
    let data = generate_container(options.records);
    let bytes = data.len() as u64;

    let mut validated_times = Vec::with_capacity(options.repeats as usize);
    for _ in 0..options.repeats {
        let started = Instant::now();
        let report = verify_bytes(&data);
        let elapsed = started.elapsed().as_nanos();
        if !report.ok || report.rejected != 0 || report.accepted != options.records as usize {
            return Err(format!(
                "benchmark validation failed: accepted={} rejected={} errors={}",
                report.accepted,
                report.rejected,
                report.errors.len()
            ));
        }
        validated_times.push(elapsed);
    }

    let mut baseline_times = Vec::with_capacity(options.repeats as usize);
    for _ in 0..options.repeats {
        let started = Instant::now();
        let count = baseline_decode_objects(&data);
        let elapsed = started.elapsed().as_nanos();
        assert_eq!(count, options.records as usize);
        baseline_times.push(elapsed);
    }

    let (best_valid, mean_valid) = stats(&validated_times);
    let (best_baseline, _mean_baseline) = stats(&baseline_times);
    let records = options.records as f64;
    let validated_rps = records * 1_000_000_000.0 / best_valid as f64;
    let baseline_rps = records * 1_000_000_000.0 / best_baseline as f64;
    let ratio = validated_rps / baseline_rps;
    let drop_percent = (1.0 - ratio) * 100.0;
    let mib_per_second = bytes as f64 / best_valid as f64 * 1_000_000_000.0 / 1_048_576.0;
    let peak_rss = peak_rss_mib();

    let json = format!(
        "{{\n  \"records\": {records},\n  \"bytes\": {bytes},\n  \"repeats\": {repeats},\n  \"best_ns\": {best_valid},\n  \"mean_ns\": {mean_valid},\n  \"records_per_second\": {validated_rps:.2},\n  \"baseline_records_per_second\": {baseline_rps:.2},\n  \"streaming_records_per_second\": {validated_rps:.2},\n  \"throughput_ratio\": {ratio:.4},\n  \"throughput_drop_percent\": {drop_percent:.2},\n  \"mib_per_second\": {mib_per_second:.2},\n  \"peak_rss_mib\": {peak_rss:.2},\n  \"accepted\": {accepted},\n  \"rejected\": 0\n}}\n",
        records = options.records,
        bytes = bytes,
        repeats = options.repeats,
        best_valid = best_valid,
        mean_valid = mean_valid,
        validated_rps = validated_rps,
        baseline_rps = baseline_rps,
        ratio = ratio,
        drop_percent = drop_percent,
        mib_per_second = mib_per_second,
        peak_rss = peak_rss,
        accepted = options.records,
    );

    if let Some(path) = &options.output {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|error| error.to_string())?;
            }
        }
        fs::write(path, &json).map_err(|error| error.to_string())?;
    }

    Ok(json)
}

pub fn default_output() -> Option<&'static Path> {
    Some(Path::new("artifacts/benchmark.json"))
}
