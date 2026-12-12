use std::fs::File;
use std::io::{BufWriter, Write};
use std::time::Instant;

use asl1::*;

const LIMIT_LOAD_SECS: f64 = 2.0;
const LIMIT_MEM_MB: f64 = 192.0;
const LIMIT_SLOWDOWN: f64 = 0.10;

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

fn cpu_time() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let after_comm = stat.rsplit(')').next().unwrap_or("");
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    let ticks = |i: usize| fields.get(i).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    (ticks(11) + ticks(12)) as f64 / 100.0
}

fn synth_table(channels: u16, frames: u32, nloops: u32) -> SampleTable {
    let blocks = (0..channels as usize)
        .map(|c| {
            (0..frames as usize)
                .map(|f| ((f * 17 + c * 4099) % 30000 - 15000) as i16)
                .collect()
        })
        .collect();
    let loops = (0..nloops)
        .map(|i| LoopRecord {
            loop_id: i,
            start_frame: (i * 37) % frames,
            end_frame: ((i * 37) % frames + 64).min(frames),
            channel_mask: 1u32 << (i % channels as u32),
            play_count: 1 + i % 4,
        })
        .collect();
    SampleTable {
        total_frames: frames,
        channels,
        sample_rate: 48000,
        loops,
        frames: blocks,
    }
}

fn write_file(path: &str, t: &SampleTable) -> u64 {
    let bytes = encode_table(t);
    let n = bytes.len() as u64;
    let mut w = BufWriter::new(File::create(path).unwrap());
    w.write_all(&bytes).unwrap();
    n
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map(|s| s.as_str()).unwrap_or("measure");
    let frames: u32 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(2_000_000);
    let channels: u16 = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(4);
    let nloops: u32 = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(4096);
    let path = "/tmp/asl1_bench.bin";

    if mode == "generate" {
        let t = synth_table(channels, frames, nloops);
        let size = write_file(path, &t);
        println!("{size}");
        return;
    }

    let size = match std::fs::metadata(path) {
        Ok(m) => m.len(),
        Err(_) => {
            let t = synth_table(channels, frames, nloops);
            write_file(path, &t)
        }
    };
    eprintln!(
        "input: {:.2} MiB, {} ch x {} frames, {} loops",
        size as f64 / (1 << 20) as f64,
        channels,
        frames,
        nloops
    );

    let mut valid_wall = f64::MAX;
    let mut valid_cpu = f64::MAX;
    let mut base_wall = f64::MAX;
    let mut base_cpu = f64::MAX;
    for _ in 0..5 {
        let c0 = cpu_time();
        let w0 = Instant::now();
        let mut fv = File::open(path).unwrap();
        let parsed = parse_reader(&mut fv).expect("synthetic table must validate");
        let wall = w0.elapsed().as_secs_f64();
        let cpu = cpu_time() - c0;
        assert_eq!(parsed.frames[0].len(), frames as usize);
        valid_wall = valid_wall.min(wall);
        valid_cpu = valid_cpu.min(cpu);
        drop(parsed);
        drop(fv);

        let c1 = cpu_time();
        let w1 = Instant::now();
        let mut fb = File::open(path).unwrap();
        let base = parse_reader_baseline(&mut fb).expect("baseline parse");
        let bwall = w1.elapsed().as_secs_f64();
        let bcpu = cpu_time() - c1;
        assert_eq!(base.total_frames, frames);
        base_wall = base_wall.min(bwall);
        base_cpu = base_cpu.min(bcpu);
        drop(base);
        drop(fb);
    }

    let rss = peak_rss_mb();
    let wall_overhead = (valid_wall - base_wall) / base_wall;
    let cpu_overhead = if base_cpu > 0.0 {
        (valid_cpu - base_cpu) / base_cpu
    } else {
        f64::NAN
    };
    let mbps = size as f64 / (1 << 20) as f64 / valid_wall;

    println!("validated load (best of 5): {valid_wall:.4}s wall, {valid_cpu:.4}s cpu");
    println!("baseline load  (best of 5): {base_wall:.4}s wall, {base_cpu:.4}s cpu");
    if cpu_overhead.is_nan() {
        println!("throughput: {mbps:.1} MiB/s | overhead: wall {:.2}%, cpu n/a",
                 wall_overhead * 100.0);
    } else {
        println!("throughput: {mbps:.1} MiB/s | overhead: wall {:.2}%, cpu {:.2}%",
                 wall_overhead * 100.0, cpu_overhead * 100.0);
    }
    println!("peak RSS: {rss:.1} MiB");

    let mut failed = false;
    let mut check = |ok: bool, msg: String| {
        println!("{} {msg}", if ok { "PASS" } else { "FAIL" });
        if !ok {
            failed = true;
        }
    };
    check(valid_wall <= LIMIT_LOAD_SECS,
          format!("load <= {LIMIT_LOAD_SECS}s (got {valid_wall:.3}s)"));
    check(rss <= LIMIT_MEM_MB,
          format!("peak RSS <= {LIMIT_MEM_MB} MiB (got {rss:.1})"));
    check(wall_overhead <= LIMIT_SLOWDOWN,
          format!("decode slowdown <= {:.0}% (got {:.2}%)",
                   LIMIT_SLOWDOWN * 100.0, wall_overhead * 100.0));
    if failed {
        std::process::exit(1);
    }
}
