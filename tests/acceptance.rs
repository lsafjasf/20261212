use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mmap_file_service::{Error, MappedStore, StoreConfig};

fn test_path(name: &str) -> std::path::PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "mmap-service-{name}-{}-{stamp}.dat",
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

fn generation_was_torn(bytes: &[u8], generation: u64) -> bool {
    let word = generation
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .rotate_left(17);
    !bytes
        .as_chunks::<8>()
        .0
        .iter()
        .all(|chunk| chunk == &word.to_le_bytes())
}

fn percentile_99(mut samples: Vec<Duration>) -> Duration {
    assert!(!samples.is_empty());
    samples.sort_unstable();
    let index = (samples.len() * 99).div_ceil(100).saturating_sub(1);
    samples[index]
}

#[test]
fn rejects_policy_values_outside_service_limits() {
    let path = test_path("limits");
    let too_large = MappedStore::open(
        StoreConfig::new(&path)
            .bank_size(1024 * 1024)
            .dirty_limit_bytes(384 * 1024 * 1024 + 1),
    );
    assert!(matches!(too_large, Err(Error::InvalidConfig(_))));

    let store = MappedStore::open(
        StoreConfig::new(&path)
            .bank_size(1024 * 1024)
            .dirty_limit_bytes(256 * 1024),
    )
    .unwrap();
    assert!(matches!(
        store.set_clean_batch_pages(0),
        Err(Error::InvalidConfig(_))
    ));
    drop(store);
    let _ = std::fs::remove_file(path);
}

#[test]
fn commit_read_and_runtime_policy_switch_round_trip() {
    let path = test_path("round-trip");
    let config = StoreConfig::new(&path)
        .bank_size(2 * 1024 * 1024)
        .dirty_limit_bytes(256 * 1024)
        .clean_batch_pages(8);
    let store = MappedStore::open(config.clone()).unwrap();
    let mut reader = store.reader();
    let mut payload = vec![0u8; 12 * 1024];

    for generation in 1..=80u64 {
        fill_generation(&mut payload, generation);
        assert_eq!(store.commit(&payload).unwrap(), generation);
        if generation % 7 == 0 {
            store.set_clean_batch_pages(1 + generation % 31).unwrap();
        }
        let snapshot = reader.latest().unwrap();
        assert_eq!(snapshot.generation(), generation);
        assert_eq!(&*snapshot, payload.as_slice());
        assert!(snapshot.verify_checksum());
    }

    let old_batch = store.set_clean_batch_pages(64).unwrap();
    assert!(old_batch >= 1);
    assert_eq!(store.clean_batch_pages(), 64);
    drop(reader);
    drop(store);

    let reopened = MappedStore::open(config).unwrap();
    let mut reader = reopened.reader();
    let snapshot = reader.latest().unwrap();
    assert_eq!(snapshot.generation(), 80);
    assert!(snapshot.verify_checksum());
    assert_eq!(&*snapshot, payload.as_slice());
    drop(snapshot);
    drop(reader);
    drop(reopened);
    let _ = std::fs::remove_file(path);
}

#[test]
fn interleaved_writes_reads_and_policy_switches_are_tear_free() {
    let path = test_path("interleaved");
    let dirty_limit = 128 * 1024usize;
    let config = StoreConfig::new(&path)
        .bank_size(2 * 1024 * 1024)
        .dirty_limit_bytes(dirty_limit)
        .clean_batch_pages(4);
    let store = Arc::new(MappedStore::open(config).unwrap());
    let done = Arc::new(AtomicBool::new(false));
    let torn = Arc::new(AtomicU64::new(0));
    let rollback = Arc::new(AtomicU64::new(0));
    let samples = Arc::new(Mutex::new(Vec::new()));
    let mut payload = vec![0u8; 8 * 1024];
    let expected_commits = 500u64;

    thread::scope(|scope| {
        for _ in 0..3 {
            let store = Arc::clone(&store);
            let done = Arc::clone(&done);
            let torn = Arc::clone(&torn);
            let rollback = Arc::clone(&rollback);
            let samples = Arc::clone(&samples);
            scope.spawn(move || {
                let mut reader = store.reader();
                let mut last_generation = 0;
                let mut local_samples = Vec::new();
                while !done.load(Ordering::Acquire) {
                    let started = Instant::now();
                    match reader.latest() {
                        Ok(snapshot) => {
                            let initial = snapshot.generation() == 0 && snapshot.is_empty();
                            let checksum_ok = snapshot.verify_checksum();
                            let pattern_ok = snapshot.len() == 8 * 1024
                                && !generation_was_torn(&snapshot, snapshot.generation());
                            let valid = initial || (checksum_ok && pattern_ok);
                            if snapshot.generation() < last_generation {
                                rollback.fetch_add(1, Ordering::Relaxed);
                            }
                            if !valid && torn.fetch_add(1, Ordering::Relaxed) < 3 {
                                let mismatch =
                                    snapshot.as_chunks::<8>().0.iter().position(|chunk| {
                                        let expected = snapshot
                                            .generation()
                                            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                                            .rotate_left(17)
                                            .to_le_bytes();
                                        chunk != &expected
                                    });
                                eprintln!(
                                    "bad snapshot gen={} len={} checksum_ok={} pattern_ok={} mismatch={:?}",
                                    snapshot.generation(),
                                    snapshot.len(),
                                    checksum_ok,
                                    pattern_ok,
                                    mismatch
                                );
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

        {
            let store = Arc::clone(&store);
            let done = Arc::clone(&done);
            scope.spawn(move || {
                let mut high = true;
                while !done.load(Ordering::Acquire) {
                    let pages = if high { 64 } else { 1 };
                    store.set_clean_batch_pages(pages).unwrap();
                    high = !high;
                    thread::sleep(Duration::from_millis(2));
                }
            });
        }

        let mut generation = 0u64;
        while generation < expected_commits {
            generation += 1;
            fill_generation(&mut payload, generation);
            let committed = store.commit(&payload).unwrap();
            assert_eq!(committed, generation);
        }
        done.store(true, Ordering::Release);
    });

    let stats = store.stats();
    let samples = samples.lock().unwrap().clone();
    let p99 = percentile_99(samples);
    assert_eq!(torn.load(Ordering::Relaxed), 0);
    assert_eq!(rollback.load(Ordering::Relaxed), 0);
    assert!(stats.max_dirty_bytes <= dirty_limit as u64, "{stats:?}");
    assert!(stats.dirty_bytes <= dirty_limit as u64, "{stats:?}");
    assert!(p99 <= Duration::from_millis(70), "reader p99 was {p99:?}");
    assert!(stats.commits >= expected_commits);
    assert!(stats.pages_flushed > 0);

    drop(store);
    let _ = std::fs::remove_file(path);
}
