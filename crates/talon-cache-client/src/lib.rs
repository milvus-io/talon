//! Reusable Talon cache data-plane client.
//!
//! This crate owns coordinator discovery, local placement, pooled worker
//! connections, range planning, and read/write exchanges. Protocol frontends
//! use it without depending on a particular filesystem or HTTP adapter.

pub mod block_reader;
pub mod coordinator_client;
mod deadline;
mod discovery;
pub mod load;
mod lock;
pub mod metrics;
mod placement;
pub mod pool;
pub mod range_stream;
mod read_error;
pub mod read_plan;
pub mod worker_client;

pub use block_reader::{BlockReader, FileView};
pub use coordinator_client::{
    CoordinatorClient, CoordinatorError, ObjectStat, Placement, ResolvedPlacement,
};
pub use load::{LoadError, LoadFailure, LoadResult};
pub use metrics::{
    NoopZoneReadObserver, ReadStats, ReadStatsSnapshot, ZoneMatch, ZoneReadObserver,
};
pub use placement::{membership_cache, placement_cache, ZonePolicy};
pub use placement_cache::{Cached, PlacementCache, RefreshReason};
pub use pool::{ConnectionPool, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT};
pub use range_stream::{RangeChunkStream, DEFAULT_TRANSFER_CHUNK_BYTES};
pub use read_error::{BlockReadError, CacheReadError};
pub use read_plan::{iter_read, plan_read, BlockSegment, ReadPlan};
pub use worker_client::{WorkerClient, WorkerError, WorkerLoadError, WriteClient};

#[cfg(test)]
#[path = "../../talon-transport/tests/support/membership.rs"]
mod membership_fixture;
