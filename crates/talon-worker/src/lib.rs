//! # talon-worker
//!
//! A worker node stores cached object data and serves it to clients. It
//! provides an in-memory [`ObjectStore`](talon_core::ObjectStore)
//! implementation, with room to add tiered/persistent backends later.

pub mod background;
mod block_key;
pub mod block_store;
pub mod cache_reset;
pub mod capacity;
mod catalog;
mod clock;
pub mod connection_admission;
mod data_error;
mod directory_sync;
pub mod eviction;
mod fd_cache;
pub mod flusher;
pub mod identity;
pub mod index;
pub mod loader;
mod lock;
mod lookup;
pub mod mapping_guard;
pub mod memory_store;
pub mod miss;
pub mod observability;
mod page_access_shard;
pub mod page_access_store;
mod page_cleanup;
pub mod page_gc;
mod page_lifecycle;
pub mod paged_store;
pub mod rate_limit;
mod recovery;
mod residency;
pub mod runtime;
pub mod sendfile;
pub mod small_store;
#[cfg(target_os = "linux")]
pub mod splice;
pub mod staging;
mod storage_address;
pub mod tokio_conn;
#[cfg(target_os = "linux")]
pub mod uring_conn;
#[cfg(target_os = "linux")]
pub mod uring_serve;
pub mod wal;
pub mod wal_checkpoint;
pub mod wal_commit;
mod worker_metrics;
pub mod write_cache;

pub use block_store::WholeBlockStore;
pub use capacity::{CacheDirConfig, CacheDirs};
pub use connection_admission::ConnectionAdmission;
pub use eviction::{CacheUnit, Lru};
pub use flusher::{FlushOutcome, FlushPolicy, FlushStats, Flusher};
pub use index::{BlockIndex, Presence};
pub use loader::{LoadOutcome, LoadTask, LoaderPool};
pub use memory_store::{MemoryInsert, MemoryPageKey, MemoryStore};
pub use miss::{touched_pages, Admission, InFlightGuard, InFlightLoads, LoadKey};
pub use observability::{serve_admin, WorkerObservability, WorkerReadiness};
pub use paged_store::PagedBlockStore;
pub use rate_limit::{NamespaceRateLimiter, Throttled};
pub use runtime::{ServeOutcome, Worker, WorkerRuntime};
pub use sendfile::{
    send_file_range, send_header_and_file_range, send_header_and_file_ranges, DEFAULT_CHUNK,
};
#[cfg(target_os = "linux")]
pub use splice::{ingest_put, splice_to_file};
pub use staging::{Checksum, Stager};
pub use worker_metrics::WorkerMetrics;
pub use write_cache::{FlushItem, WriteCache};

pub mod dynamic_config;
