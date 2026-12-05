//! Provider-neutral, bounded HTTP runtime shared by Talon's object-store gateways.

mod audit;
mod authorization;
pub mod azure;
mod cache_mark;
mod config;
mod metrics;
mod model;
mod origin_metadata;
mod read_conditions;
mod runtime;
pub mod s3;
mod tls;

pub use audit::{GatewayAuditSink, SecurityAuditEvent};
pub use authorization::{
    AuthorizationGrant, AuthorizationPolicy, AuthorizationPolicyError, GatewayAuthenticationError,
    GatewayAuthenticator,
};
pub use azure::azure_auth;
pub use cache_mark::{
    CacheFallback, CacheLookup, CacheMarkError, CachePopulation, EffectiveDecision,
    AZURE_CACHE_MARK_HEADER, S3_CACHE_MARK_HEADER,
};
pub use config::{GatewayConfig, GatewayConfigError, GatewayMode, GatewaySecurity, OriginAuthMode};
pub use metrics::GatewayMetrics;
pub use model::{
    AuthenticatedPrincipal, FailureReason, GatewayAccess, GatewayAccessRequirement, GatewayAdapter,
    GatewayOperation, GatewayOutcome, GatewayRequestContext, GatewayResponse, GatewayRoute,
    GatewayTarget, ProviderProtocol,
};
pub use origin_metadata::{OriginMetadataIndex, OriginObjectMetadata};
pub use runtime::{
    gateway_router, serve, serve_tls, GatewayReadiness, GatewayRuntime, GatewayTlsServeError,
    REQUEST_ID_HEADER,
};
pub use s3::s3_auth;
pub use tls::{
    GatewayClientAuthConfig, GatewayClientAuthMode, GatewayConnectionInfo, GatewayMtlsIdentity,
    GatewayTlsConfig, GatewayTlsError, GatewayTlsListener,
};
