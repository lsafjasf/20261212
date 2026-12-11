use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::checksum::checksum64;
use crate::dirty::DirtyState;
use crate::error::{Error, Result};
use crate::ffi::Mapping;
use crate::layout::{
    BANK_HEADER_BYTES, HEADER_REGION_BYTES, PAGE_SIZE, STORE_MAGIC, STORE_VERSION, StoreHeader,
    bank_offset, checked_bank_count, max_payload, pages_for_touched_bank, store_len,
};
use crate::reader::Reader;
use crate::{DEFAULT_CLEAN_BATCH_PAGES, DEFAULT_DIRTY_LIMIT_BYTES};

const MAX_DIRTY_PAGES: usize = usize::MAX / PAGE_SIZE;

#[derive(Clone, Debug)]
pub struct StoreConfig {
    path: PathBuf,
    bank_count: usize,
    bank_size: usize,
    dirty_limit_bytes: usize,
    clean_batch_pages: u64,
}

impl StoreConfig {
    /// Creates a configuration with four 96 MiB banks and a 384 MiB dirty-page
    /// limit.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            bank_count: 4,
            bank_size: 96 * 1024 * 1024,
            dirty_limit_bytes: DEFAULT_DIRTY_LIMIT_BYTES as usize,
            clean_batch_pages: DEFAULT_CLEAN_BATCH_PAGES,
        }
    }

    /// Sets the number of reusable generation banks (2 through 64).
    pub fn bank_count(mut self, count: usize) -> Self {
        self.bank_count = count;
        self
    }

    /// Sets the byte size of every bank; must be page-aligned.
    pub fn bank_size(mut self, bytes: usize) -> Self {
        self.bank_size = bytes;
        self
    }

    /// Sets the hard cap for pages written but not yet synchronously cleaned.
    pub fn dirty_limit_bytes(mut self, bytes: usize) -> Self {
        self.dirty_limit_bytes = bytes;
        self
    }

    /// Sets the initial number of pages processed per cleaner iteration.
    pub fn clean_batch_pages(mut self, pages: u64) -> Self {
        self.clean_batch_pages = pages;
        self
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[derive(Clone, Debug, Default)]
pub struct StoreStats {
    pub published_generation: u64,
    pub commits: u64,
    pub bytes_committed: u64,
    pub clean_batches: u64,
    pub pages_flushed: u64,
    pub bytes_flushed: u64,
    pub clean_errors: u64,
    pub dirty_bytes: u64,
    pub max_dirty_bytes: u64,
    pub clean_batch_pages: u64,
}

#[derive(Default)]
pub(crate) struct Counters {
    commits: AtomicU64,
    bytes_committed: AtomicU64,
    clean_batches: AtomicU64,
    pages_flushed: AtomicU64,
    clean_errors: AtomicU64,
}

pub(crate) struct Inner {
    pub(crate) path: PathBuf,
    pub(crate) bank_count: usize,
    pub(crate) bank_size: usize,
    pub(crate) mapping: Mapping,
    pub(crate) readers: Vec<AtomicU64>,
    pub(crate) bank_epochs: Vec<AtomicU64>,
    pub(crate) bank_gates: Vec<RwLock<()>>,
    pub(crate) dirty: Mutex<DirtyState>,
    pub(crate) dirty_cv: Condvar,
    pub(crate) dirty_limit_pages: usize,
    pub(crate) clean_batch_pages: AtomicU64,
    pub(crate) shutdown: Arc<AtomicBool>,
    pub(crate) write_lock: Mutex<()>,
    pub(crate) counters: Counters,
    pub(crate) _file: File,
}

pub struct MappedStore {
    pub(crate) inner: Arc<Inner>,
    cleaner: Option<JoinHandle<()>>,
}

impl MappedStore {
    /// Opens or creates the mapped store and starts its background cleaner.
    pub fn open(config: StoreConfig) -> Result<Self> {
        validate_config(&config)?;

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&config.path)?;
        let total_len = store_len(config.bank_count, config.bank_size)
            .ok_or_else(|| Error::InvalidConfig("store length overflow".into()))?;

        let existing_len = file.metadata()?.len();
        if existing_len < total_len as u64 {
            file.set_len(total_len as u64)?;
        }

        let mapping = Mapping::new(&file, total_len)?;
        if existing_len < HEADER_REGION_BYTES as u64 {
            initialize_store(&mapping, &config)?;
        } else {
            validate_store(&mapping, &config)?;
        }

        let published = published_atomic(&mapping);
        let generation = published.load(Ordering::Acquire);
        validate_published_bank(&mapping, &config, generation)?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let inner = Arc::new(Inner {
            path: config.path.clone(),
            bank_count: config.bank_count,
            bank_size: config.bank_size,
            mapping,
            readers: (0..config.bank_count).map(|_| AtomicU64::new(0)).collect(),
            bank_epochs: (0..config.bank_count).map(|_| AtomicU64::new(0)).collect(),
            bank_gates: (0..config.bank_count).map(|_| RwLock::new(())).collect(),
            dirty: Mutex::new(DirtyState::new(config.bank_count)),
            dirty_cv: Condvar::new(),
            dirty_limit_pages: config.dirty_limit_bytes / PAGE_SIZE,
            clean_batch_pages: AtomicU64::new(config.clean_batch_pages),
            shutdown: Arc::clone(&shutdown),
            write_lock: Mutex::new(()),
            counters: Counters::default(),
            _file: file,
        });

        let weak = Arc::downgrade(&inner);
        let cleaner = thread::Builder::new()
            .name("mmap-page-cleaner".into())
            .spawn(move || cleaner_loop(weak, shutdown))?;

        Ok(Self {
            inner,
            cleaner: Some(cleaner),
        })
    }

    /// Creates an independent monotonic reader.
    pub fn reader(&self) -> Reader {
        Reader::new(Arc::clone(&self.inner))
    }
}

fn validate_config(config: &StoreConfig) -> Result<()> {
    if config.path.as_os_str().is_empty() {
        return Err(Error::InvalidConfig("store path is empty".into()));
    }
    if !checked_bank_count(config.bank_count) {
        return Err(Error::InvalidConfig(
            "bank count must be between 2 and 64".into(),
        ));
    }
    if config.bank_size < BANK_HEADER_BYTES + PAGE_SIZE
        || !config.bank_size.is_multiple_of(PAGE_SIZE)
    {
        return Err(Error::InvalidConfig(
            "bank size must be page-aligned and hold at least one data page".into(),
        ));
    }
    if store_len(config.bank_count, config.bank_size).is_none() {
        return Err(Error::InvalidConfig("store length overflow".into()));
    }
    let dirty_pages = config.dirty_limit_bytes / PAGE_SIZE;
    if dirty_pages == 0 || dirty_pages > MAX_DIRTY_PAGES {
        return Err(Error::InvalidConfig(
            "dirty limit must allow at least one page".into(),
        ));
    }
    if config.dirty_limit_bytes > DEFAULT_DIRTY_LIMIT_BYTES as usize {
        return Err(Error::InvalidConfig(format!(
            "dirty limit must not exceed {} bytes",
            DEFAULT_DIRTY_LIMIT_BYTES
        )));
    }
    if config.clean_batch_pages == 0 || config.clean_batch_pages > u32::MAX as u64 {
        return Err(Error::InvalidConfig(
            "clean batch must be between 1 and u32::MAX pages".into(),
        ));
    }
    Ok(())
}

fn max_payload_for_dirty_limit(pages: usize) -> usize {
    pages
        .saturating_mul(PAGE_SIZE)
        .saturating_sub(BANK_HEADER_BYTES)
}

fn initialize_store(mapping: &Mapping, config: &StoreConfig) -> Result<()> {
    let header = mapping.as_ptr().cast::<StoreHeader>();
    unsafe {
        ptr::write(std::ptr::addr_of_mut!((*header).magic), STORE_MAGIC);
        ptr::write(std::ptr::addr_of_mut!((*header).version), STORE_VERSION);
        ptr::write(
            std::ptr::addr_of_mut!((*header).bank_count),
            config.bank_count as u32,
        );
        ptr::write(
            std::ptr::addr_of_mut!((*header).bank_size),
            config.bank_size as u64,
        );
        ptr::write(std::ptr::addr_of_mut!((*header).reserved), [0; 3]);
    }
    published_atomic(mapping).store(0, Ordering::Release);

    let bank = unsafe { mapping.as_ptr().add(bank_offset(0, config.bank_size)) };
    let bank_header = crate::layout::BankHeader {
        magic: crate::layout::BANK_MAGIC,
        generation: 0,
        payload_len: 0,
        checksum: checksum64(&[]),
        data_offset: BANK_HEADER_BYTES as u64,
        reserved: [0; 3],
    };
    unsafe {
        ptr::write(bank.cast::<crate::layout::BankHeader>(), bank_header);
    }
    fence(Ordering::Release);

    mapping.msync(0, HEADER_REGION_BYTES)?;
    mapping.msync(bank_offset(0, config.bank_size), BANK_HEADER_BYTES)?;
    Ok(())
}

fn validate_store(mapping: &Mapping, config: &StoreConfig) -> Result<()> {
    let header = mapping.as_ptr().cast::<StoreHeader>();
    let magic = unsafe { ptr::read(std::ptr::addr_of!((*header).magic)) };
    let version = unsafe { ptr::read(std::ptr::addr_of!((*header).version)) };
    let bank_count = unsafe { ptr::read(std::ptr::addr_of!((*header).bank_count)) };
    let bank_size = unsafe { ptr::read(std::ptr::addr_of!((*header).bank_size)) };
    if magic != STORE_MAGIC {
        return Err(Error::CorruptFile("bad store magic".into()));
    }
    if version != STORE_VERSION {
        return Err(Error::CorruptFile(format!(
            "unsupported store version {}",
            version
        )));
    }
    if bank_count as usize != config.bank_count {
        return Err(Error::InvalidConfig(format!(
            "bank count mismatch: file has {}, configuration has {}",
            bank_count, config.bank_count
        )));
    }
    if bank_size as usize != config.bank_size {
        return Err(Error::InvalidConfig(format!(
            "bank size mismatch: file has {}, configuration has {}",
            bank_size, config.bank_size
        )));
    }
    Ok(())
}

fn validate_published_bank(mapping: &Mapping, config: &StoreConfig, generation: u64) -> Result<()> {
    let bank = generation as usize % config.bank_count;
    let header = read_bank_header(mapping, config.bank_size, bank);
    if header.magic != crate::layout::BANK_MAGIC {
        return Err(Error::CorruptFile(format!("bank {bank} has bad magic")));
    }
    if header.generation != generation {
        return Err(Error::CorruptFile(format!(
            "published generation {generation} points to bank generation {}",
            header.generation
        )));
    }
    let max = max_payload(config.bank_size);
    if header.payload_len as usize > max {
        return Err(Error::CorruptFile(format!(
            "bank {bank} payload length {} exceeds {max}",
            header.payload_len
        )));
    }
    Ok(())
}

pub(crate) fn read_bank_header(
    mapping: &Mapping,
    bank_size: usize,
    bank: usize,
) -> crate::layout::BankHeader {
    let ptr = unsafe {
        mapping
            .as_ptr()
            .add(bank_offset(bank, bank_size))
            .cast::<crate::layout::BankHeader>()
    };
    unsafe { ptr::read(ptr) }
}

pub(crate) fn published_atomic(mapping: &Mapping) -> &AtomicU64 {
    let offset = std::mem::offset_of!(StoreHeader, published_generation);
    unsafe { &*mapping.as_ptr().add(offset).cast::<AtomicU64>() }
}

fn cleaner_loop(inner: Weak<Inner>, shutdown: Arc<AtomicBool>) {
    loop {
        let Some(inner) = inner.upgrade() else {
            return;
        };
        let mut dirty = inner
            .dirty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        while !shutdown.load(Ordering::Acquire) && dirty.dirty_pages() == 0 {
            let (guard, _) = inner
                .dirty_cv
                .wait_timeout(dirty, Duration::from_millis(200))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            dirty = guard;
        }
        if shutdown.load(Ordering::Acquire) {
            cleanup_before_exit(&inner, &mut dirty);
            return;
        }

        let batch = inner.clean_batch_pages.load(Ordering::Acquire).max(1) as usize;
        let mapping = &inner.mapping;
        let bank_size = inner.bank_size;
        let result = dirty.clean_batch(batch, |bank, start, count| {
            let offset = bank_offset(bank, bank_size) + start * PAGE_SIZE;
            mapping.msync(offset, count * PAGE_SIZE)
        });

        match result {
            Ok(cleaned) if cleaned > 0 => {
                inner.counters.clean_batches.fetch_add(1, Ordering::Relaxed);
                inner
                    .counters
                    .pages_flushed
                    .fetch_add(cleaned as u64, Ordering::Relaxed);
                inner.dirty_cv.notify_all();
            }
            Ok(_) => {}
            Err(_) => {
                inner.counters.clean_errors.fetch_add(1, Ordering::Relaxed);
                drop(dirty);
                thread::sleep(Duration::from_millis(10));
                continue;
            }
        }
    }
}

fn cleanup_before_exit(inner: &Inner, dirty: &mut DirtyState) {
    if dirty.dirty_pages() == 0 {
        return;
    }
    let pages = dirty.dirty_pages();
    let mapping = &inner.mapping;
    let bank_size = inner.bank_size;
    let result = dirty.clean_batch(pages, |bank, start, count| {
        let offset = bank_offset(bank, bank_size) + start * PAGE_SIZE;
        mapping.msync(offset, count * PAGE_SIZE)
    });
    match result {
        Ok(cleaned) => {
            inner
                .counters
                .pages_flushed
                .fetch_add(cleaned as u64, Ordering::Relaxed);
        }
        Err(_) => {
            inner.counters.clean_errors.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Drop for MappedStore {
    fn drop(&mut self) {
        self.inner.shutdown.store(true, Ordering::Release);
        let _guard = self
            .inner
            .dirty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.dirty_cv.notify_all();
        drop(_guard);

        if let Some(handle) = self.cleaner.take() {
            let _ = handle.join();
        }
    }
}

impl MappedStore {
    /// Copies `payload` into an inactive bank and atomically publishes it as a
    /// new complete generation.
    ///
    /// The call applies backpressure while the writer waits for an old snapshot
    /// pin to drain or for dirty-page budget to become available.
    pub fn commit(&self, payload: &[u8]) -> Result<u64> {
        let max = self.max_payload_len();
        if payload.len() > max {
            return Err(Error::PayloadTooLarge {
                size: payload.len(),
                max,
            });
        }
        let touched_pages = pages_for_touched_bank(payload.len());
        if touched_pages > self.inner.dirty_limit_pages {
            return Err(Error::PayloadTooLarge {
                size: payload.len(),
                max: max_payload_for_dirty_limit(self.inner.dirty_limit_pages),
            });
        }

        let sum = checksum64(payload);
        let _writer = self
            .inner
            .write_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let published = published_atomic(&self.inner.mapping);
        let previous = published.load(Ordering::Acquire);
        let generation = previous.checked_add(1).ok_or(Error::GenerationExhausted)?;
        let bank = generation as usize % self.inner.bank_count;

        let mut dirty = self
            .inner
            .dirty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            let additional = dirty.uncovered_pages(bank, 0, touched_pages);
            if dirty.dirty_pages() + additional <= self.inner.dirty_limit_pages {
                dirty.insert(bank, 0, touched_pages);
                break;
            }
            dirty = self
                .inner
                .dirty_cv
                .wait(dirty)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }

        let _gate = self.inner.bank_gates[bank]
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.bank_epochs[bank].fetch_add(1, Ordering::AcqRel);
        while self.inner.readers[bank].load(Ordering::Acquire) != 0 {
            thread::yield_now();
        }

        let base = unsafe {
            self.inner
                .mapping
                .as_ptr()
                .add(bank_offset(bank, self.inner.bank_size))
        };
        let data = unsafe { base.add(BANK_HEADER_BYTES) };
        unsafe {
            ptr::copy_nonoverlapping(payload.as_ptr(), data, payload.len());
        }

        let header = crate::layout::BankHeader {
            magic: crate::layout::BANK_MAGIC,
            generation,
            payload_len: payload.len() as u64,
            checksum: sum,
            data_offset: BANK_HEADER_BYTES as u64,
            reserved: [0; 3],
        };
        unsafe {
            ptr::write(base.cast::<crate::layout::BankHeader>(), header);
        }
        fence(Ordering::Release);
        published.store(generation, Ordering::Release);
        self.inner.bank_epochs[bank].fetch_add(1, Ordering::Release);

        self.inner.counters.commits.fetch_add(1, Ordering::Relaxed);
        self.inner
            .counters
            .bytes_committed
            .fetch_add(payload.len() as u64, Ordering::Relaxed);
        self.inner.dirty_cv.notify_all();
        drop(dirty);
        Ok(generation)
    }

    /// Replaces the cleaner batch size at runtime.
    ///
    /// Returns the previous batch size. The change is visible to the cleaner's
    /// next iteration and does not alter the publication protocol.
    pub fn set_clean_batch_pages(&self, pages: u64) -> Result<u64> {
        if pages == 0 {
            return Err(Error::InvalidConfig(
                "clean batch must contain at least one page".into(),
            ));
        }
        if pages > u32::MAX as u64 {
            return Err(Error::InvalidConfig(
                "clean batch exceeds supported page count".into(),
            ));
        }
        let previous = self.inner.clean_batch_pages.swap(pages, Ordering::AcqRel);
        self.inner.dirty_cv.notify_all();
        Ok(previous)
    }

    /// Returns the current cleaner batch size in pages.
    pub fn clean_batch_pages(&self) -> u64 {
        self.inner.clean_batch_pages.load(Ordering::Acquire)
    }

    /// Returns the latest fully published generation.
    pub fn published_generation(&self) -> u64 {
        published_atomic(&self.inner.mapping).load(Ordering::Acquire)
    }

    /// Returns the largest payload accepted by this configuration.
    pub fn max_payload_len(&self) -> usize {
        max_payload(self.inner.bank_size)
            .min(max_payload_for_dirty_limit(self.inner.dirty_limit_pages))
    }

    /// Returns the mapped file path.
    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// Returns a consistent snapshot of service counters and dirty-page usage.
    pub fn stats(&self) -> StoreStats {
        let dirty = self
            .inner
            .dirty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        StoreStats {
            published_generation: self.published_generation(),
            commits: self.inner.counters.commits.load(Ordering::Relaxed),
            bytes_committed: self.inner.counters.bytes_committed.load(Ordering::Relaxed),
            clean_batches: self.inner.counters.clean_batches.load(Ordering::Relaxed),
            pages_flushed: self.inner.counters.pages_flushed.load(Ordering::Relaxed),
            bytes_flushed: self
                .inner
                .counters
                .pages_flushed
                .load(Ordering::Relaxed)
                .saturating_mul(PAGE_SIZE as u64),
            clean_errors: self.inner.counters.clean_errors.load(Ordering::Relaxed),
            dirty_bytes: (dirty.dirty_pages() as u64).saturating_mul(PAGE_SIZE as u64),
            max_dirty_bytes: (dirty.max_pages_seen() as u64).saturating_mul(PAGE_SIZE as u64),
            clean_batch_pages: self.clean_batch_pages(),
        }
    }
}
