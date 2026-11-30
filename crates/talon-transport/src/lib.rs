//! # talon-transport
//!
//! Wire-protocol primitives shared by Talon's control and data planes.
//!
//! [`FrameHeader`] is the compact, versioned, fixed-size header that prefixes
//! every frame on both planes. The control plane follows the header with a
//! bincode-encoded [`ControlMessage`] (see [`codec`]); the data plane follows
//! it with raw payload bytes (never wrapped), so the hot path can
//! `sendfile`/`splice` straight from a file into the socket.
//!
//! See [`frame`] for the byte layout.

pub mod codec;
pub mod control_tls;
pub mod data;
pub mod frame;
pub mod limits;
pub mod pool;
mod request;
pub mod shutdown;
pub mod uring;

pub use codec::{
    decode, encode, encode_for_schema, CodecError, ControlMessage, LoadBlockFailure,
    LoadBlockRequest, ObjectEntry, ZonedNodeInfo, CONTROL_SCHEMA_VERSION,
    MIN_CONTROL_SCHEMA_VERSION,
};
pub use data::{
    decode_cached_block_put_header, decode_cached_namespace_request, decode_cached_request,
    decode_delete, decode_error_payload, decode_namespace_request, decode_put_header,
    decode_request, decode_versioned_namespace_request, decode_versioned_request,
    encode_cached_block_put_header, encode_cached_namespace_request, encode_cached_request,
    encode_delete, encode_error, encode_namespace_request, encode_put_header, encode_request,
    encode_typed_error, encode_versioned_namespace_request, encode_versioned_request,
    response_header_ok, CachedBlockPutRequest, CachedRangeRequest, DataError, DataErrorCode,
    DataPlaneError, DeleteRequest, NamespaceScopedCachedRange, NamespaceScopedRange,
    NamespaceScopedVersionedRange, PutRequest, RangeRequest, VersionedRangeRequest,
};
pub use frame::{Flags, FrameError, FrameHeader, MsgType, HEADER_LEN, MAGIC, PROTOCOL_VERSION};
pub use limits::{
    max_payload_for, read_frame, ConnectionLimit, ReadFrameError, DEFAULT_READ_TIMEOUT,
    MAX_CONTROL_PAYLOAD_LEN,
};
pub use pool::{Channel, CheckoutError, Connector, Pool, PoolConfig, PooledConnection};
pub use request::{
    current_credential_broker, request_timeout, RequestContext, CREDENTIAL_REQUEST_TIMEOUT,
};

pub mod envelope;
