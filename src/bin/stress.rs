use std::env;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mmap_file_service::{MappedStore, StoreConfig};

const READER_P99_LIMIT: Duration = Duration::from_millis(70);
const THROUGHPUT_RATIO_FLOOR: f64 = 0.75;
const DIRTY_LIMIT_BYTES: u64 = 384 * 1024 * 1024;

#[derive(Debug)]
struct Options {
    seconds: u64,
    payload_bytes: usize,
    bank_mib: usize,
    dirty_mib: usize,
    readers: usize,
    batch_min: u64,
    batch_max: u64,
    prefix: PathBuf,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            seconds: 3,
            payload_bytes: 64 * 1024,
            bank_mib: 96,
            dirty_mib: 384,
            readers: 3,
            batch_min: 1,
            batch_max: 256,
            prefix: env::temp_dir(),
        }
    }
}

#[derive(Debug)]
struct RunResult {
    commits: u64,
    elapsed: Duration,
    bytes_per_second: f64,
    torn: u64,
    rollback: u64,
    p99: Duration,
    max_dirty_bytes: u64,
    dirty_limit_bytes: u64,
    clean_batch_pages: u64,
}

fn main() {
    let options = match parse_options() {
        Ok(options) => options,
        Err(message) => {
            eprintln!("mmap-stress: {message}");
            eprintln!("usage: mmap-stress [--seconds N] [--payload BYTES] [--bank-mib N]");
            eprintln!("                   [--dirty-mib N] [--readers N] [--prefix DIR]");
            std::process::exit(2);
        }
    };

    let baseline = run_scenario(&options, false).unwrap_or_else(|err| fail(&err.to_string()));
    let interleaved = run_scenario(&options, true).unwrap_or_else(|err| fail(&err.to_string()));
    let ratio = if baseline.bytes_per_second > 0.0 {
        interleaved.bytes_per_second / baseline.bytes_per_second
    } else {
        0.0
    };
    let passed = interleaved.torn == 0
        && interleaved.rollback == 0
        && interleaved.p99 <= READER_P99_LIMIT
        && ratio >= THROUGHPUT_RATIO_FLOOR
        && interleaved.max_dirty_bytes <= interleaved.dirty_limit_bytes
        && interleaved.dirty_limit_bytes <= DIRTY_LIMIT_BYTES;

    println!(
        "{{\"baseline\":{},\"interleaved\":{},\"throughput_ratio\":{ratio:.4},\"passed\":{passed}}}",
        json_result(&baseline),
        json_result(&interleaved),
    );
    if !passed {
        std::process::exit(1);
    }
}

fn fail(message: &str) -> ! {
    eprintln!("mmap-stress: {message}");
    std::process::exit(2);
}

fn parse_options() -> Result<Options, String> {
    let mut options = Options::default();
    let mut args = env::args().skip(1);
    while let Some(flag) = args.next() {
        let value = args
            .next()
            .ok_or_else(|| format!("missing value for {flag}"))?;
        let parsed = || {
            value
                .parse::<u64>()
                .map_err(|_| format!("invalid value for {flag}: {value}"))
        };
        match flag.as_str() {
            "--seconds" => options.seconds = parsed()?.max(1),
            "--payload" => options.payload_bytes = parsed()? as usize,
            "--bank-mib" => options.bank_mib = parsed()? as usize,
            "--dirty-mib" => options.dirty_mib = parsed()? as usize,
            "--readers" => options.readers = parsed()? as usize,
            "--batch-min" => options.batch_min = parsed()?.max(1),
            "--batch-max" => options.batch_max = parsed()?.max(1),
            "--prefix" => options.prefix = PathBuf::from(value),
            _ => return Err(format!("unknown option {flag}")),
        }
    }
    if options.payload_bytes < 8 || options.payload_bytes % 8 != 0 {
        return Err("payload must be a multiple of 8 bytes".into());
    }
    if options.batch_min > options.batch_max {
        return Err("batch-min must not exceed batch-max".into());
    }
    if options.readers == 0 {
        return Err("readers must be at least one".into());
    }
    Ok(options)
}

fn unique_path(prefix: &std::path::Path, label: &str) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    prefix.join(format!(
        "mmap-stress-{label}-{}-{stamp}.dat",
        std::process::id()
    ))
}

fn fill_generation(bytes: &mut [u8], generation: u64) {
    let word = generation
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .rotate_left(17);
    for chunk in bytes.as_chunks_mut::<8>().0 {
        chunk.copy_from_slice(&word.to_le_bytes());
    }
}

fn snapshot_is_valid(snapshot: &[u8], generation: u64, expected_len: usize) -> bool {
    if generation == 0 && snapshot.is_empty() {
        return true;
    }
    if snapshot.len() != expected_len {
        return false;
    }
    let word = generation
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .rotate_left(17);
    snapshot
        .as_chunks::<8>()
        .0
        .iter()
        .all(|chunk| chunk == &word.to_le_bytes())
}

fn percentile_99(mut samples: Vec<Duration>) -> Duration {
    if samples.is_empty() {
        return Duration::ZERO;
    }
    samples.sort_unstable();
    let index = (samples.len() * 99).div_ceil(100).saturating_sub(1);
    samples[index]
}

fn json_result(result: &RunResult) -> String {
    format!(
        "{{\"commits\":{},\"elapsed_ms\":{},\"bytes_per_second\":{:.2},\"torn\":{},\"rollback\":{},\"reader_p99_ms\":{:.3},\"max_dirty_bytes\":{},\"dirty_limit_bytes\":{},\"clean_batch_pages\":{}}}",
        result.commits,
        result.elapsed.as_millis(),
        result.bytes_per_second,
        result.torn,
        result.rollback,
        result.p99.as_secs_f64() * 1000.0,
        result.max_dirty_bytes,
        result.dirty_limit_bytes,
        result.clean_batch_pages,
    )
}

fn run_scenario(options: &Options, switching: bool) -> Result<RunResult, String> {
    let label = if switching { "interleaved" } else { "baseline" };
    let path = unique_path(&options.prefix, label);
    let bank_size = options.bank_mib * 1024 * 1024;
    let dirty_limit = options.dirty_mib.min(384) * 1024 * 1024;
    let baseline_batch = (options.batch_min + options.batch_max) / 2;
    let config = StoreConfig::new(&path)
        .bank_size(bank_size)
        .dirty_limit_bytes(dirty_limit)
        .clean_batch_pages(if switching {
            options.batch_min
        } else {
            baseline_batch
        });
    let store = Arc::new(
        MappedStore::open(config).map_err(|err| format!("open {}: {err}", path.display()))?,
    );
    let done = Arc::new(AtomicBool::new(false));
    let torn = Arc::new(AtomicU64::new(0));
    let rollback = Arc::new(AtomicU64::new(0));
    let samples = Arc::new(Mutex::new(Vec::new()));
    let mut payload = vec![0u8; options.payload_bytes];
    let started = Instant::now();

    thread::scope(|scope| {
        for _ in 0..options.readers {
            let store = Arc::clone(&store);
            let done = Arc::clone(&done);
            let torn = Arc::clone(&torn);
            let rollback = Arc::clone(&rollback);
            let samples = Arc::clone(&samples);
            let payload_len = options.payload_bytes;
            scope.spawn(move || {
                let mut reader = store.reader();
                let mut last_generation = 0;
                let mut local_samples = Vec::new();
                while !done.load(Ordering::Acquire) {
                    let started = Instant::now();
                    match reader.latest() {
                        Ok(snapshot) => {
                            let valid = snapshot.verify_checksum()
                                && snapshot_is_valid(&snapshot, snapshot.generation(), payload_len);
                            if snapshot.generation() < last_generation {
                                rollback.fetch_add(1, Ordering::Relaxed);
                            }
                            if !valid {
                                torn.fetch_add(1, Ordering::Relaxed);
                            }
                            last_generation = last_generation.max(snapshot.generation());
                        }
                        Err(_) => {
                            torn.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    local_samples.push(started.elapsed());
                }
                samples.lock().unwrap().extend(local_samples);
            });
        }

        if switching {
            let store = Arc::clone(&store);
            let done = Arc::clone(&done);
            scope.spawn(move || {
                let mut use_min = true;
                while !done.load(Ordering::Acquire) {
                    let pages = if use_min {
                        options.batch_min
                    } else {
                        options.batch_max
                    };
                    let _ = store.set_clean_batch_pages(pages);
                    use_min = !use_min;
                    thread::sleep(Duration::from_millis(2));
                }
            });
        }

        let writer_result = (|| -> Result<(), String> {
            let mut generation = store.published_generation();
            while started.elapsed() < Duration::from_secs(options.seconds) {
                generation += 1;
                fill_generation(&mut payload, generation);
                let committed = store
                    .commit(&payload)
                    .map_err(|err| format!("commit generation {generation}: {err}"))?;
                if committed != generation {
                    return Err(format!(
                        "generation order changed: expected {generation}, got {committed}"
                    ));
                }
            }
            Ok(())
        })();
        done.store(true, Ordering::Release);
        writer_result
    })?;

    let elapsed = started.elapsed();
    let stats = store.stats();
    let samples = samples.lock().unwrap().clone();
    let result = RunResult {
        commits: stats.commits,
        elapsed,
        bytes_per_second: stats.bytes_committed as f64 / elapsed.as_secs_f64(),
        torn: torn.load(Ordering::Relaxed),
        rollback: rollback.load(Ordering::Relaxed),
        p99: percentile_99(samples),
        max_dirty_bytes: stats.max_dirty_bytes,
        dirty_limit_bytes: dirty_limit as u64,
        clean_batch_pages: store.clean_batch_pages(),
    };
    drop(store);
    let _ = std::fs::remove_file(path);
    Ok(result)
}
