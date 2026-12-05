//! # talon-worker
//!
//! A worker node stores cached object data and serves it to clients. It
//! provides an in-memory [`ObjectStore`](talon_core::ObjectStore)
//! implementation, with room to add tiered/persistent backends later.

mod cache;
mod disk;
pub mod eviction;
mod filesystem;
pub mod index;
mod page_lifecycle;
mod residency;
pub mod runtime;
mod server;
pub mod small_store;
mod worker_metrics;
mod write_back;

pub use cache::{background, loader, memory_store, miss, rate_limit};
pub use disk::{block_store, paged_store};
pub use filesystem::{cache_reset, capacity, identity, mapping_guard, page_access_store, sendfile};
pub use page_lifecycle::page_gc;
pub use server::{connection_admission, dynamic_config, observability, tokio_conn};
#[cfg(target_os = "linux")]
pub use server::{splice, uring_conn, uring_serve};
pub use write_back::{flusher, staging, wal, wal_checkpoint, wal_commit, write_cache};

pub use cache::loader::{LoadOutcome, LoadTask, LoaderPool};
pub use cache::memory_store::{MemoryInsert, MemoryPageKey, MemoryStore};
pub use cache::miss::{touched_pages, Admission, InFlightGuard, InFlightLoads, LoadKey};
pub use cache::rate_limit::{NamespaceRateLimiter, Throttled};
pub use disk::block_store::WholeBlockStore;
pub use disk::paged_store::PagedBlockStore;
pub use eviction::{CacheUnit, Lru};
pub use filesystem::capacity::{CacheDirConfig, CacheDirs};
pub use filesystem::sendfile::{
    send_file_range, send_header_and_file_range, send_header_and_file_ranges, DEFAULT_CHUNK,
};
pub use index::{BlockIndex, Presence};
pub use runtime::{ServeOutcome, Worker, WorkerRuntime};
pub use server::connection_admission::ConnectionAdmission;
pub use server::observability::{serve_admin, WorkerObservability, WorkerReadiness};
#[cfg(target_os = "linux")]
pub use server::splice::{ingest_put, splice_to_file};
pub use worker_metrics::WorkerMetrics;
pub use write_back::flusher::{FlushOutcome, FlushPolicy, FlushStats, Flusher};
pub use write_back::staging::{Checksum, Stager};
pub use write_back::write_cache::{FlushItem, WriteCache};
