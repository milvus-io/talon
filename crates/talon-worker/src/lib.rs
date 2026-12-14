//! # talon-worker
//!
//! A worker node stores cached object data and serves it to clients. It
//! provides an in-memory [`ObjectStore`](talon_core::ObjectStore)
//! implementation, with room to add tiered/persistent backends later.

mod admin;
mod admission;
mod connection;
mod fs;
pub mod index;
mod meta;
pub mod runtime;
mod scheduler;
mod store;
mod worker_metrics;
mod write_back;

pub use admin::{dynamic_config, mapping_guard, observability};
pub use admission::{loader, miss, rate_limit};
pub use connection::{connection_admission, sendfile, tokio_conn};
#[cfg(target_os = "linux")]
pub use connection::{splice, uring_conn, uring_serve};
pub use fs::{cache_reset, capacity, identity, page_access_store};
pub use index::eviction;
pub use scheduler::{background, page_gc};
pub use store::{block_store, memory_store, paged_store, small_store};
pub use write_back::{flusher, staging, wal, wal_checkpoint, wal_commit, write_cache};

pub use admin::observability::{serve_admin, WorkerObservability, WorkerReadiness};
pub use admission::loader::{LoadOutcome, LoadTask, LoaderPool};
pub use admission::miss::{touched_pages, Admission, InFlightGuard, InFlightLoads, LoadKey};
pub use admission::rate_limit::{NamespaceRateLimiter, Throttled};
pub use connection::connection_admission::ConnectionAdmission;
pub use connection::sendfile::{
    send_file_range, send_header_and_file_range, send_header_and_file_ranges, DEFAULT_CHUNK,
};
#[cfg(target_os = "linux")]
pub use connection::splice::{ingest_put, splice_to_file};
pub use fs::capacity::{CacheDirConfig, CacheDirs};
pub use index::access::{BlockIndex, Presence};
pub use index::eviction::{CacheUnit, Lru};
pub use runtime::{ServeOutcome, Worker, WorkerRuntime};
pub use store::block_store::WholeBlockStore;
pub use store::memory_store::{MemoryInsert, MemoryPageKey, MemoryStore};
pub use store::paged_store::PagedBlockStore;
pub use worker_metrics::WorkerMetrics;
pub use write_back::flusher::{FlushOutcome, FlushPolicy, FlushStats, Flusher};
pub use write_back::staging::{Checksum, Stager};
pub use write_back::write_cache::{FlushItem, WriteCache};

#[cfg(feature = "fuzzing")]
pub use fs::page_access_shard::fuzz_page_access_shard;
#[cfg(feature = "fuzzing")]
pub use meta::packed::catalog::{FuzzPackedCatalog, FuzzPackedLocation};
#[cfg(feature = "fuzzing")]
pub use meta::packed::key_codec::{fuzz_packed_key_decode_raw, fuzz_packed_key_roundtrip};
#[cfg(feature = "fuzzing")]
pub use store::catalog::{
    fuzz_catalog_record, fuzz_catalog_recovery, fuzz_catalog_snapshot_record,
};
#[cfg(feature = "fuzzing")]
pub use store::paged_store::lifecycle::{FuzzCheckpointOutcome, FuzzPagedEnv};
