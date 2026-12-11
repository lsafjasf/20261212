use std::fs::File;
use std::io::{BufWriter, Write};
use std::time::Instant;

use bintable::*;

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

/// Process CPU time (user + system) in seconds; robust to machine load.
fn cpu_time() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let after_comm = stat.rsplit(')').next().unwrap_or("");
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    // fields[0] = state (field 3); utime = field 14 -> idx 11, stime -> idx 12
    let ticks = |i: usize| fields.get(i).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    (ticks(11) + ticks(12)) as f64 / 100.0
}

fn bench_spec() -> TableSpec {
    TableSpec {
        cols: vec![
            ColSpec::Fixed(8),
            ColSpec::Var { max: 24, term: 0x1F },
            ColSpec::Fixed(4),
            ColSpec::Var { max: 40, term: 0x1F },
            ColSpec::Fixed(2),
            ColSpec::Var { max: 16, term: 0x1F },
        ],
        pad_byte: 0x00,
        max_pad: 7,
        marker: vec![0x1E, 0x0A],
    }
}

fn generate(path: &str, rows: usize) -> u64 {
    let spec = bench_spec();
    let enc = Encoder::new(spec);
    let mut w = BufWriter::new(File::create(path).unwrap());
    w.write_all(&enc.header()).unwrap();
    let mut total = 0u64;
    for i in 0..rows {
        let key = (i as u64).to_le_bytes();
        let name = format!("row-{}-payload", i);
        let flags = (i as u32).to_le_bytes();
        let note = format!("note-{}-{}", i % 997, i % 31);
        let pair = [(i % 200) as u8 + 1, (i % 70) as u8 + 1];
        let tail = format!("t{}", i % 7);
        let cols: Vec<&[u8]> = vec![
            &key,
            name.as_bytes(),
            &flags,
            note.as_bytes(),
            &pair,
            tail.as_bytes(),
        ];
        let row = enc.row(&cols);
        total += row.len() as u64;
        w.write_all(&row).unwrap();
    }
    w.flush().unwrap();
    total
}

fn run(spec: &TableSpec, path: &str, validating: bool) -> (Stats, f64) {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = File::open(path).unwrap();
    let mut head = [0u8; 64];
    let n = f.read(&mut head).unwrap();
    let (_, hdr_len) = decode_header(&head[..n]).unwrap();
    f.seek(SeekFrom::Start(hdr_len as u64)).unwrap();
    let sink = &mut |_buf: &[u8], ranges: &[(usize, usize)]| {
        let mut acc = std::hint::black_box(0u64);
        for &(s, e) in ranges {
            acc = acc.wrapping_add((e - s) as u64);
        }
        std::hint::black_box(acc);
    };
    let wall = Instant::now();
    let cpu0 = cpu_time();
    let stats = if validating {
        parse_reader_validating(spec, f, sink, &mut |_| {}).unwrap()
    } else {
        parse_reader_baseline(spec, f, sink).unwrap()
    };
    let _ = wall.elapsed();
    (stats, cpu_time() - cpu0)
}

fn main() {
    let rows: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(2_000_000);
    let path = std::env::temp_dir().join("bintable_bench.btb");
    let path = path.to_str().unwrap().to_string();

    let bytes = generate(&path, rows);
    let spec = bench_spec();
    println!(
        "generated {} rows, {:.1} MiB at {}",
        rows,
        bytes as f64 / 1048576.0,
        path
    );

    // Best-of-3, interleaved, to smooth out cache/scheduler noise.
    let mut bt = f64::MAX;
    let mut vt = f64::MAX;
    let mut bs = Stats::default();
    let mut vs = Stats::default();
    for _ in 0..5 {
        let (s, t) = run(&spec, &path, false);
        bs = s;
        bt = bt.min(t);
        let (s, t) = run(&spec, &path, true);
        vs = s;
        vt = vt.min(t);
    }
    let mem_val = peak_rss_mb();

    assert_eq!(bs.rows, vs.rows, "row count mismatch");
    assert_eq!(vs.errors, 0, "unexpected errors on healthy data");

    let overhead = (vt - bt) / bt * 100.0;
    println!("baseline   : {:.3}s cpu  ({} rows)", bt, bs.rows);
    println!(
        "validating : {:.3}s  ({} rows, {} errors)",
        vt, vs.rows, vs.errors
    );
    println!("overhead   : {:.1}%  (cpu time, limit 18%)", overhead);
    println!("peak RSS   : {:.1} MiB (limit 256 MiB)", mem_val);

    std::fs::remove_file(&path).ok();
    if overhead > 18.0 {
        eprintln!("FAIL: parse time overhead exceeds 18%");
        std::process::exit(1);
    }
    if mem_val > 256.0 {
        eprintln!("FAIL: peak memory exceeds 256 MiB");
        std::process::exit(1);
    }
    println!("OK");
}
