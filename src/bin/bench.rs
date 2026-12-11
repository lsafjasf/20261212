use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::time::Instant;

use subidx::{Entry, Header, baseline_file, encode_header, encode_record, parse_file};

const TEXT_MIB: usize = 32;

fn peak_rss_mb() -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let kb: f64 = rest
                .trim()
                .trim_end_matches("kB")
                .trim()
                .parse()
                .unwrap_or(0.0);
            return kb / 1024.0;
        }
    }
    0.0
}

fn generate(path: &PathBuf, rows: u32) -> (Header, f64) {
    let text_len = (TEXT_MIB * 1024 * 1024) as u32;
    let duration = 86_400_000u32;
    let header = Header::healthy(rows, text_len, duration, 8, 0);
    let file = File::create(path).unwrap();
    let mut writer = BufWriter::with_capacity(256 * 1024, file);
    writer.write_all(&encode_header(&header)).unwrap();

    let start_time = Instant::now();
    for i in 0..rows {
        let start_ms = ((i as u64 * 37) % (duration as u64 - 1_000)) as u32;
        let text_offset = ((i as u64 * 131) % (text_len as u64 - 512)) as u32;
        let entry = Entry {
            sequence: i + 1,
            start_ms,
            end_ms: start_ms + 250 + (i % 500),
            text_offset,
            text_len: 32 + (i % 128),
            layer: (i % 8) as u16 + 1,
            flags: if i % 11 == 0 { 1 } else { 0 },
        };
        writer.write_all(&encode_record(&entry)).unwrap();
    }
    writer.flush().unwrap();
    drop(writer);
    let file = OpenOptions::new().write(true).open(path).unwrap();
    file.set_len(header.file_len).unwrap();
    (header, start_time.elapsed().as_secs_f64())
}

fn main() {
    let rows: u32 = std::env::args()
        .nth(1)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(2_000_000);
    let path = std::env::temp_dir().join(format!("subidx-bench-{}.sti", std::process::id()));
    let (header, generation_seconds) = generate(&path, rows);
    println!(
        "generated {} records, {:.1} MiB index, generation {:.2}s",
        rows,
        header.index_len as f64 / 1_048_576.0,
        generation_seconds
    );

    let mut best_baseline = f64::INFINITY;
    let mut best_validating = f64::INFINITY;
    let mut baseline_rows = 0;
    let mut validating_rows = 0;
    let mut validating_errors = 0;
    for _ in 0..3 {
        let start = Instant::now();
        let (_, baseline_entries) = baseline_file(&path).unwrap();
        best_baseline = best_baseline.min(start.elapsed().as_secs_f64());
        baseline_rows = baseline_entries.len();
        drop(baseline_entries);

        let start = Instant::now();
        let index = parse_file(&path).unwrap();
        best_validating = best_validating.min(start.elapsed().as_secs_f64());
        validating_rows = index.entries.len();
        validating_errors = index.errors.len();
        drop(index);
    }

    let bytes = header.index_len as f64;
    let baseline_mib_s = bytes / best_baseline / 1_048_576.0;
    let validating_mib_s = bytes / best_validating / 1_048_576.0;
    let slowdown = if best_validating > best_baseline {
        (best_validating / best_baseline - 1.0) * 100.0
    } else {
        0.0
    };
    let rss = peak_rss_mb();

    println!(
        "baseline  : {:>8.3}s  {:>8.1} MiB/s",
        best_baseline, baseline_mib_s
    );
    println!(
        "validating: {:>8.3}s  {:>8.1} MiB/s",
        best_validating, validating_mib_s
    );
    println!("open      : {:>8.3}s  (limit 2.000s)", best_validating);
    println!("slowdown  : {:>8.1}%  (limit 14%)", slowdown);
    println!("peak RSS  : {:>8.1} MiB (limit 160 MiB)", rss);
    println!(
        "rows      : baseline={} validating={}",
        baseline_rows, validating_rows
    );
    println!("errors    : {}", validating_errors);

    let _ = std::fs::remove_file(&path);
    let mut failed = false;
    if baseline_rows != rows as usize || validating_rows != rows as usize {
        eprintln!("FAIL: healthy rows were not restored");
        failed = true;
    }
    if validating_errors != 0 {
        eprintln!("FAIL: healthy input produced validation errors");
        failed = true;
    }
    if best_validating > 2.0 {
        eprintln!("FAIL: open exceeded 2 seconds");
        failed = true;
    }
    if slowdown > 14.0 {
        eprintln!("FAIL: validating throughput loss exceeded 14%");
        failed = true;
    }
    if rss > 160.0 {
        eprintln!("FAIL: peak memory exceeded 160 MiB");
        failed = true;
    }
    if failed {
        std::process::exit(1);
    }
    println!("OK");
}
