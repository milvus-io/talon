//! Native async client for reading objects through a Talon cache cluster.
//!
//! # Cache namespace
//!
//! Select a namespace on each request. Omitting it uses `default`; metadata,
//! block reads and retries retain the namespace of their enclosing request.
//!
//! ```no_run
//! use talon_rust_client::{ClientBuilder, RequestOptions, parse_uri};
//!
//! # async fn example() -> Result<(), talon_rust_client::Error> {
//! let client = ClientBuilder::default().with_coordinator("coordinator:7000").build()?;
//! let options = RequestOptions::default().with_namespace("analytics");
//! let object = parse_uri("s3://bucket/key")?;
//! let bytes = client.read(&object, 0, Some(4096), None, &options).await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Availability zones
//!
//! Construction reads `TALON_ZONE` and `TALON_ZONE_AFFINITY` overrides.
//! Discovery supplies any unset affinity or zone. If discovery has no zone,
//! the environment-based client can look up `TALON_NODE_NAME` using its Pod
//! service account (`get nodes` RBAC required).
//! [`ClientBuilder::with_zone_options`] supplies explicit per-client overrides.
//! With affinity enabled, reads and LOAD stay in the local zone and fail
//! when no local owner can serve them.
//!
//! # Typed errors
//!
//! The SDK re-exports the error types carried by [`Error`], along with
//! [`CacheReadError`] and the worker's [`DataErrorCode`]. These are the original
//! types, including their existing variants, conversions and error sources.
//! Treat them as public API; diagnostic text is for people, not classification.
//!
//! Use [`Error::kind`] and [`Error::fallback_eligible`] for runtime decisions.
//! The diagnostic retains the last worker address on an exhausted replica read.
//!
//! ```
//! use talon_rust_client::{BlockReadError, DataErrorCode, DataPlaneError, Error, ErrorKind, WorkerError};
//!
//! let error = Error::from(BlockReadError::AllReplicasFailed {
//!     worker: "worker-1:9000".into(),
//!     worker_id: "worker-1".into(),
//!     instance_id: Some("instance-1".into()),
//!     source: WorkerError::Remote(DataPlaneError {
//!         code: DataErrorCode::Timeout,
//!         message: "request timed out".into(),
//!     }),
//! });
//! assert_eq!(error.kind(), ErrorKind::Timeout);
//! assert!(error.fallback_eligible());
//! let diagnostic = error.to_string();
//! assert!(diagnostic.contains("worker-1:9000"));
//! assert!(diagnostic.contains("request timed out"));
//! ```

mod client;
mod error;
mod zone;
pub use zone::ZoneOptions;

pub use client::{
    parse_uri, Client, ClientBuilder, LoadRequest, RequestOptions,
    DEFAULT_MAX_IN_FLIGHT_BLOCK_READS,
};
pub use error::{Error, ErrorKind, UriError};
pub use talon_cache_client::{
    BlockReadError, CacheReadError, CoordinatorError, LoadError, LoadFailure, LoadResult,
    ObjectStat, WorkerError, WorkerLoadError,
};
pub use talon_core::{ObjectId, Version, MAX_EXACT_READ_LEN, UNCHECKED_VERSION};
pub use talon_transport::{DataErrorCode, DataPlaneError, ObjectEntry};

pub use talon_telemetry::{TraceContext, TraceParent};
