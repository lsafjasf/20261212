//! A memory-mapped file service with immutable committed generations.
//!
//! Writers commit a payload into an inactive mapped bank and publish its
//! generation with a single release store. Readers pin the published bank and
//! revalidate its incarnation, so a bank cannot be observed while the writer is
//! replacing it. A background cleaner flushes dirty pages in a configurable
//! batch; changing that batch at runtime never changes reader visibility.

mod checksum;
mod dirty;
mod error;
mod ffi;
mod layout;
mod reader;
mod store;

pub use error::{Error, Result};
pub use reader::{Reader, Snapshot};
pub use store::{MappedStore, StoreConfig, StoreStats};

/// Default number of pages cleaned by one background iteration (1 MiB).
pub const DEFAULT_CLEAN_BATCH_PAGES: u64 = 256;

/// Default hard limit for dirty mapped pages (384 MiB).
pub const DEFAULT_DIRTY_LIMIT_BYTES: u64 = 384 * 1024 * 1024;
