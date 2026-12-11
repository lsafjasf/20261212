use std::fmt;
use std::ops::Deref;
use std::sync::atomic::Ordering;
use std::sync::{Arc, TryLockError};
use std::thread;
use std::time::Duration;

use crate::checksum::checksum64;
use crate::error::{Error, Result};
use crate::layout::{BANK_HEADER_BYTES, BANK_MAGIC, max_payload};
use crate::store::{Inner, read_bank_header};

pub struct Reader {
    inner: Arc<Inner>,
    last_seen: u64,
}

impl Reader {
    pub(crate) fn new(inner: Arc<Inner>) -> Self {
        Self {
            inner,
            last_seen: 0,
        }
    }

    /// Returns a pinned snapshot of the latest fully published generation.
    ///
    /// The returned snapshot is immutable and keeps its mapped bank from being
    /// reclaimed until it is dropped.
    pub fn latest(&mut self) -> Result<Snapshot> {
        loop {
            let generation =
                crate::store::published_atomic(&self.inner.mapping).load(Ordering::Acquire);
            let bank = generation as usize % self.inner.bank_count;
            let gate = match self.inner.bank_gates[bank].try_read() {
                Ok(gate) => gate,
                Err(TryLockError::WouldBlock) => {
                    thread::yield_now();
                    continue;
                }
                Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            };
            let generation_now =
                crate::store::published_atomic(&self.inner.mapping).load(Ordering::Acquire);
            if generation != generation_now {
                drop(gate);
                continue;
            }
            let epoch_before = self.inner.bank_epochs[bank].load(Ordering::Acquire);
            if epoch_before & 1 != 0 {
                drop(gate);
                thread::yield_now();
                continue;
            }

            self.inner.readers[bank].fetch_add(1, Ordering::AcqRel);
            let published_now =
                crate::store::published_atomic(&self.inner.mapping).load(Ordering::Acquire);
            let epoch_after = self.inner.bank_epochs[bank].load(Ordering::Acquire);
            if generation != published_now || epoch_before != epoch_after || epoch_after & 1 != 0 {
                self.unpin(bank);
                drop(gate);
                continue;
            }

            let header = read_bank_header(&self.inner.mapping, self.inner.bank_size, bank);
            let len = header.payload_len as usize;
            if header.magic != BANK_MAGIC
                || header.generation != generation
                || header.data_offset as usize != BANK_HEADER_BYTES
                || len > max_payload(self.inner.bank_size)
            {
                self.unpin(bank);
                drop(gate);
                return Err(Error::CorruptFile(format!(
                    "generation {generation} in bank {bank} failed validation"
                )));
            }

            if generation < self.last_seen {
                self.unpin(bank);
                drop(gate);
                thread::yield_now();
                continue;
            }
            self.last_seen = generation;
            drop(gate);

            let data = unsafe {
                self.inner
                    .mapping
                    .as_ptr()
                    .add(crate::layout::bank_offset(bank, self.inner.bank_size))
                    .add(BANK_HEADER_BYTES)
            };
            return Ok(Snapshot {
                inner: Arc::clone(&self.inner),
                bank,
                generation,
                checksum: header.checksum,
                data,
                len,
            });
        }
    }

    /// Blocks until a generation at or above `target_generation` is visible.
    pub fn wait_for(&mut self, target_generation: u64) -> Result<Snapshot> {
        loop {
            let snapshot = self.latest()?;
            if snapshot.generation >= target_generation {
                return Ok(snapshot);
            }
            drop(snapshot);
            thread::sleep(Duration::from_micros(100));
        }
    }

    /// Returns the last generation observed by this reader.
    pub fn last_seen_generation(&self) -> u64 {
        self.last_seen
    }

    fn unpin(&self, bank: usize) {
        self.inner.readers[bank].fetch_sub(1, Ordering::Release);
    }
}

pub struct Snapshot {
    inner: Arc<Inner>,
    bank: usize,
    generation: u64,
    checksum: u64,
    data: *const u8,
    len: usize,
}

// Snapshots point at immutable mapped data. The pin held in `inner` prevents
// the writer from replacing that bank, so moving the handle is sound.
unsafe impl Send for Snapshot {}
unsafe impl Sync for Snapshot {}

impl Snapshot {
    /// Returns the immutable generation number represented by this snapshot.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Returns the payload length in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns whether this snapshot is the empty initial generation.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Recomputes the payload checksum and compares it with the mapped header.
    pub fn verify_checksum(&self) -> bool {
        checksum64(self.as_ref()) == self.checksum
    }

    /// Returns the immutable payload bytes.
    pub fn as_slice(&self) -> &[u8] {
        self.as_ref()
    }
}

impl AsRef<[u8]> for Snapshot {
    fn as_ref(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.data, self.len) }
    }
}

impl Deref for Snapshot {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_ref()
    }
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("generation", &self.generation)
            .field("bank", &self.bank)
            .field("len", &self.len)
            .finish()
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.inner.readers[self.bank].fetch_sub(1, Ordering::Release);
    }
}
