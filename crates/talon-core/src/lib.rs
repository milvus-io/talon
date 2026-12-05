//! # talon-core
//!
//! Shared types, traits, and protocol definitions for the Talon distributed
//! object store cache. All other Talon crates depend on this crate.

mod cluster;
pub mod config;
#[cfg(feature = "dns-cache")]
pub mod dns_cache;
pub mod error;
pub mod namespace;
pub mod namespace_policy;
pub mod namespace_rules;
mod object;
mod observability;
pub mod placement;
pub mod rate_limit;
mod rate_limit_config;
pub mod request;

pub use backend::{AccessScope, BackendStore, ListPage, ListedObject, ObjectStat, ResolvedBackend};
pub use block::{page_len, BlockForm, BlockMeta, LoadHint, PresentBitmap};
pub use cluster::{control_identity, node, status, worker_membership};
pub use config::{
    azure_sas_from_env, gcs_bearer_from_env, parse_bool_value, s3_secret_key_from_env,
    s3_session_token_from_env, BucketConfig, ConfigVar, FuseConfig, FuseConfigPatch,
    NamespaceCacheConfig, Patch, WorkerConfig, WorkerConfigPatch, FUSE_ENV_SCHEMA,
    WORKER_ENV_SCHEMA,
};
pub use control_identity::{
    ControlTlsConfig, ControlTlsConfigPatch, WorkloadIdentity, WorkloadIdentityError, WorkloadRole,
};
pub use error::{Error, Result};
pub use key::{
    Backend, BlockId, ObjectId, PageIndex, Version, MAX_EXACT_READ_LEN, UNCHECKED_VERSION,
};
pub use metrics::{Counter, Gauge, Histogram, Metrics};
pub use namespace::{
    NamespaceContext, NamespaceId, NamespaceIdError, DEFAULT_NAMESPACE, MAX_NAMESPACE_ID_BYTES,
};
pub use namespace_policy::{ObjectNamespace, ObjectNamespacePolicy};
pub use node::{NodeId, NodeInfo, NodeRole};
pub use object::{backend, block, key, store};
pub use observability::{metrics, trace};
pub use placement::{cache_membership_epoch, rank_cache_workers, CachePlacementTable};
pub use rate_limit::{
    Gcra, MetricLimits, RateDecision, RateLimit, RateLimitError, RateLimitPolicy, RateMetric,
};
pub use request::{
    BrokerConfig, OriginOptions, ValidatedBrokerConfig, BROKER_INITIAL_ATTEMPTS,
    BROKER_INITIAL_BACKOFF_MS, BROKER_INITIAL_RETRY_DELAY_MS, BROKER_REQUEST_TIMEOUT_MS,
    CREDENTIAL_BROKER_KEY, MAX_CREDENTIAL_BROKER_BYTES,
};
pub use status::{
    NodeHealth, NodeMetricsSnapshot, NodeStatus, NodeStatusError, MAX_NODE_STATUS_BYTES,
    MAX_STATUS_FIELD_BYTES, MAX_STATUS_LABELS, MAX_STATUS_LABEL_KEY_BYTES,
    MAX_STATUS_LABEL_VALUE_BYTES, NODE_STATUS_SCHEMA_VERSION, NODE_ZONE_LABEL,
};
pub use store::{BlockHandle, ObjectStore};
pub use trace::{init_tracing, RequestId};

/// Maximum business payload of a control frame. Persistent membership admission
/// and transport readers share this bound so every legal registry is discoverable.
pub const MAX_CONTROL_PAYLOAD_BYTES: usize = 1 << 20;

pub mod dynamic_config;
