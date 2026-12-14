#[cfg(test)]
#[path = "../../../crates/talon-transport/tests/support/membership.rs"]
mod membership_fixture;

use std::sync::Arc;
use tokio::sync::Semaphore;

use crate::{Error, ObjectEntry, ObjectId, ObjectStat, TraceParent, UriError, Version};
use futures::stream::{FuturesUnordered, StreamExt};
use talon_cache_client::pool::{DEFAULT_IDLE_TTL, DEFAULT_MAX_IDLE_PER_ADDR};
use talon_cache_client::{
    iter_read, BlockReader, BlockSegment, ConnectionPool, CoordinatorClient, PlacementCache,
};

const PLACEMENT_TTL_MS: u64 = 30_000;
const REPLICAS_K: u8 = 1;

// Limit task allocation and let other logical reads make progress.
const MAX_CONCURRENT_BLOCK_READS_PER_READ: usize = 8;
/// One file in a batch prewarm request. Size belongs to the supplied version.
#[derive(Debug, Clone)]
pub struct LoadRequest {
    /// Object to warm.
    pub object: ObjectId,
    /// Exact source version used for cache identity and conditional reads.
    pub version: Version,
    /// File size supplied by the caller; no HEAD is issued.
    pub size: u64,
}
/// Default active block-read budget shared by a client and all its clones.
pub const DEFAULT_MAX_IN_FLIGHT_BLOCK_READS: usize = 1024;

/// Options for one SDK operation; never changes the shared client.
/// Defaults to the `default` namespace and inherited tracing. Chain configuration
/// methods directly; no build step is needed. Copies can be reused concurrently.
#[derive(Clone, Copy, Default)]
pub struct RequestOptions<'a> {
    parent: TraceParent<'a>,
    namespace: Option<&'a str>,
    credential_broker: Option<&'a str>,
}

impl<'a> RequestOptions<'a> {
    /// Select a namespace, preserving the trace parent and Broker descriptor.
    /// Names are validated before dispatch, including empty reads and loads.
    /// The name must remain valid until the request completes.
    #[must_use = "request options are immutable; use the returned options"]
    pub fn with_namespace<'b>(self, namespace: &'b str) -> RequestOptions<'b>
    where
        'a: 'b,
    {
        RequestOptions {
            parent: self.parent,
            namespace: Some(namespace),
            credential_broker: self.credential_broker,
        }
    }

    /// Select a trace parent, preserving the namespace and Broker descriptor.
    /// A derived copy may borrow a shorter-lived parent than the reusable base.
    #[must_use = "request options are immutable; use the returned options"]
    pub fn with_parent<'b>(self, parent: TraceParent<'b>) -> RequestOptions<'b>
    where
        'a: 'b,
    {
        RequestOptions {
            parent,
            namespace: self.namespace,
            credential_broker: self.credential_broker,
        }
    }

    /// Set the JSON Broker descriptor with `request` and `origin.endpoint`.
    /// An omitted or empty `url` uses the worker's credential endpoint when configured.
    /// S3 providers also require `origin.region` for request signing.
    /// Preserves the namespace and trace parent; `None` clears the descriptor.
    /// JSON is validated before dispatch, including empty reads and loads.
    /// The JSON string must remain valid until the request completes.
    #[must_use = "request options are immutable; use the returned options"]
    pub fn with_credential_broker<'b>(
        self,
        credential_broker: impl Into<Option<&'b str>>,
    ) -> RequestOptions<'b>
    where
        'a: 'b,
    {
        RequestOptions {
            parent: self.parent,
            namespace: self.namespace,
            credential_broker: credential_broker.into(),
        }
    }

    fn credential_context(&self) -> Result<talon_transport::RequestContext, String> {
        match self.credential_broker {
            Some(json) => talon_transport::RequestContext::from_properties(&[(
                talon_core::CREDENTIAL_BROKER_KEY,
                json,
            )]),
            None => Ok(talon_transport::RequestContext::default()),
        }
    }

    fn namespace_id(&self) -> Result<talon_core::NamespaceId, talon_core::NamespaceIdError> {
        let name = self.namespace.unwrap_or(talon_core::DEFAULT_NAMESPACE);
        talon_core::NamespaceContext::new(name)?;
        Ok(if name == talon_core::DEFAULT_NAMESPACE {
            talon_core::NamespaceId::Unattributed
        } else {
            talon_core::NamespaceId::named(name)
        })
    }
}

/// A reusable, runtime-owning-neutral Talon client.
#[derive(Clone)]
pub struct Client {
    coordinator: CoordinatorClient,
    reader: BlockReader,
    block_read_permits: Arc<Semaphore>,
    block_size: u32,
}

/// Collects client configuration without allocating connection pools or caches.
///
/// Defaults to 256 MiB blocks and 8 idle connections per peer address.
/// A coordinator address must be supplied before [`build`](Self::build).
pub struct ClientBuilder {
    coordinator: String,
    block_size: u32,
    max_idle_per_addr: usize,
    max_in_flight_block_reads: usize,
    zone_options: Option<crate::ZoneOptions>,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self {
            coordinator: String::new(),
            block_size: 256 << 20,
            max_idle_per_addr: DEFAULT_MAX_IDLE_PER_ADDR,
            max_in_flight_block_reads: DEFAULT_MAX_IN_FLIGHT_BLOCK_READS,
            zone_options: None,
        }
    }
}

impl ClientBuilder {
    /// Set the coordinator address (`host:port`).
    pub fn with_coordinator(mut self, coordinator: impl Into<String>) -> Self {
        self.coordinator = coordinator.into();
        self
    }

    /// Set the block size in bytes; it must match the workers' block size.
    pub fn with_block_size(mut self, block_size: u32) -> Self {
        self.block_size = block_size;
        self
    }

    /// Set the idle connection limit per peer in both coordinator and worker pools.
    /// This does not cap in-flight connections or change the idle TTL and timeouts.
    pub fn with_max_idle_per_addr(mut self, max_idle_per_addr: usize) -> Self {
        self.max_idle_per_addr = max_idle_per_addr;
        self
    }

    /// Set the active block-read limit shared by this client and its clones.
    ///
    /// Defaults to 1024. A permit covers placement resolution, worker attempts,
    /// and retries for one block. Metadata calls and separate clients have
    /// independent budgets. Waiting and active reads release capacity on cancellation.
    pub fn with_max_in_flight_block_reads(mut self, max: usize) -> Self {
        self.max_in_flight_block_reads = max;
        self
    }

    /// Override AZ environment settings for this client. An absent zone may
    /// still come from the Coordinator.
    /// Passing the default options explicitly disables affinity.
    pub fn with_zone_options(mut self, options: crate::ZoneOptions) -> Self {
        self.zone_options = Some(options);
        self
    }

    /// Validate configuration and start shared background discovery on its own thread.
    /// No caller Tokio runtime is required at construction.
    pub fn build(self) -> Result<Client, Error> {
        let Self {
            coordinator,
            block_size,
            max_idle_per_addr,
            max_in_flight_block_reads,
            zone_options,
        } = self;
        let zone_policy = match zone_options {
            Some(options) => {
                options.validate()?;
                talon_cache_client::ZonePolicy::explicit(options.zone, options.affinity)
            }
            None => talon_cache_client::ZonePolicy::from_env().map_err(Error::InvalidArgument)?,
        };
        if coordinator.is_empty() {
            return Err(Error::InvalidArgument(
                "coordinator must be non-empty".into(),
            ));
        }
        if block_size == 0 {
            return Err(Error::InvalidArgument("block_size must be non-zero".into()));
        }
        if max_idle_per_addr == 0 {
            return Err(Error::InvalidArgument(
                "max_idle_per_addr must be non-zero".into(),
            ));
        }
        if max_in_flight_block_reads == 0 || max_in_flight_block_reads > Semaphore::MAX_PERMITS {
            return Err(Error::InvalidArgument(
                "max_in_flight_block_reads is outside the supported nonzero range".into(),
            ));
        }
        // Keep control and data connections in separate pools.
        let coordinator = CoordinatorClient::with_pool(
            coordinator,
            Arc::new(ConnectionPool::with_limits(
                max_idle_per_addr,
                DEFAULT_IDLE_TTL,
            )),
        );
        let cache = Arc::new(PlacementCache::new(PLACEMENT_TTL_MS));
        let reader = BlockReader::new(coordinator.clone(), cache, REPLICAS_K)
            .with_worker_pool(Arc::new(ConnectionPool::with_limits(
                max_idle_per_addr,
                DEFAULT_IDLE_TTL,
            )))
            .with_zone_policy(
                zone_policy,
                Arc::new(talon_cache_client::NoopZoneReadObserver),
            );
        Ok(Client {
            coordinator,
            reader,
            block_read_permits: Arc::new(Semaphore::new(max_in_flight_block_reads)),
            block_size,
        })
    }
}

impl Client {
    /// Address of the coordinator used by this client.
    pub fn coordinator_addr(&self) -> &str {
        self.coordinator.addr()
    }

    /// Logical block size used for range planning.
    pub fn block_size(&self) -> u32 {
        self.block_size
    }

    /// Prewarm a file's specified version on its Maglev primary workers.
    /// The caller supplies the size of this version; LOAD issues no HEAD.
    /// Waits for all blocks, returning an error on any failure.
    /// Completed data remains cached on failure and is subject to eviction.
    pub async fn load(
        &self,
        object: &ObjectId,
        version: &Version,
        size: u64,
        options: &crate::RequestOptions<'_>,
    ) -> Result<crate::LoadResult, crate::LoadError> {
        let context = options
            .credential_context()
            .map_err(crate::LoadError::InvalidArgument)?;
        let namespace = options
            .namespace_id()
            .map_err(|error| crate::LoadError::InvalidArgument(error.to_string()))?;
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let op = talon_telemetry::Operation::new("talon.load", "internal", options.parent);
        let result = context
            .scope(op.scope(self.reader.load(
                &talon_cache_client::FileView {
                    object,
                    version,
                    size,
                    block_size: self.block_size,
                },
                now_ms,
                &namespace,
            )))
            .await;
        op.outcome(if result.is_ok() { "success" } else { "error" });
        result
    }

    /// Prewarm files with one protocol batch per worker/chunk, without HEAD.
    /// Results follow input order. On partial failure, `LoadError::failed_files`
    /// lists failed/unconfirmed input indices; omitted files succeeded. Other files
    /// continue after individual failures. Completed fills remain cached.
    /// Uses the same placement and shared RPC budget as LOAD.
    /// All input files share the request's credential context.
    pub async fn batch_load(
        &self,
        requests: &[LoadRequest],
        options: &crate::RequestOptions<'_>,
    ) -> Result<Vec<crate::LoadResult>, crate::LoadError> {
        let context = options
            .credential_context()
            .map_err(crate::LoadError::InvalidArgument)?;
        let namespace = options
            .namespace_id()
            .map_err(|error| crate::LoadError::InvalidArgument(error.to_string()))?;
        let files = requests
            .iter()
            .map(|request| talon_cache_client::FileView {
                object: &request.object,
                version: &request.version,
                size: request.size,
                block_size: self.block_size,
            })
            .collect::<Vec<_>>();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let op = talon_telemetry::Operation::new("talon.batch_load", "internal", options.parent);
        let result = context
            .scope(op.scope(self.reader.batch_load(&files, now_ms, &namespace)))
            .await;
        op.outcome(if result.is_ok() { "success" } else { "error" });
        result
    }

    /// Return an object's current size and source version.
    pub async fn stat(
        &self,
        object: &ObjectId,
        options: &crate::RequestOptions<'_>,
    ) -> Result<ObjectStat, Error> {
        let context = options
            .credential_context()
            .map_err(Error::InvalidArgument)?;
        let namespace = options
            .namespace_id()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let op = talon_telemetry::Operation::new("talon.stat", "internal", options.parent);
        let result = context
            .scope(op.scope(self.stat_inner(object, &namespace)))
            .await;
        op.outcome(if result.is_ok() { "success" } else { "error" });
        result
    }

    async fn stat_inner(
        &self,
        object: &ObjectId,
        namespace: &talon_core::NamespaceId,
    ) -> Result<ObjectStat, Error> {
        Ok(self.coordinator.stat_object(object, namespace).await?)
    }

    /// List objects below a mount-relative prefix.
    pub async fn list(
        &self,
        prefix: &str,
        options: &crate::RequestOptions<'_>,
    ) -> Result<Vec<ObjectEntry>, Error> {
        let context = options
            .credential_context()
            .map_err(Error::InvalidArgument)?;
        let namespace = options
            .namespace_id()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let op = talon_telemetry::Operation::new("talon.list", "internal", options.parent);
        let result = context
            .scope(op.scope(self.coordinator.list_objects(prefix, &namespace)))
            .await;
        op.outcome(if result.is_ok() { "success" } else { "error" });
        Ok(result?)
    }

    /// Read an object range into a newly allocated buffer.
    ///
    /// `known_stat` pins all returned bytes to its exact source version. Workers
    /// serve matching cached bytes or conditionally fill them from the origin;
    /// a version mismatch fails the read instead of substituting newer bytes.
    /// Large ranges are planned lazily, with at most eight block reads in flight
    /// per logical read. Assembly retains byte order without intermediate block buffers.
    /// Implicit stat and block RPCs share the request's credential and trace context.
    pub async fn read(
        &self,
        object: &ObjectId,
        offset: u64,
        length: Option<u64>,
        known_stat: Option<&ObjectStat>,
        options: &crate::RequestOptions<'_>,
    ) -> Result<Vec<u8>, Error> {
        let context = options
            .credential_context()
            .map_err(Error::InvalidArgument)?;
        let namespace = options
            .namespace_id()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let op = talon_telemetry::Operation::new("talon.read", "internal", options.parent);
        let result = context
            .scope(op.scope(self.read_inner(object, offset, length, known_stat, &namespace)))
            .await;
        op.outcome(if result.is_ok() { "success" } else { "error" });
        result
    }

    /// Read exactly `[offset, offset + length)`.
    ///
    /// Objects smaller than 1 MiB use ordinary version-pinned reads and their
    /// configured small-object caching. For larger objects, both coordinates are
    /// part of cache identity: overlapping ranges never hit, and a miss fetches
    /// only these bytes, even across a block boundary. Lengths above 1 MiB,
    /// overflow, and ranges beyond EOF are errors. Zero length returns empty.
    /// `known_stat` and request options have the same semantics as [`read`](Self::read).
    /// Workers must have small storage enabled and support exact reads for all object sizes.
    pub async fn read_exact(
        &self,
        object: &ObjectId,
        offset: u64,
        length: u64,
        known_stat: Option<&ObjectStat>,
        options: &crate::RequestOptions<'_>,
    ) -> Result<Vec<u8>, Error> {
        if length > talon_core::MAX_EXACT_READ_LEN {
            return Err(Error::InvalidArgument(
                "exact read length exceeds 1 MiB".into(),
            ));
        }
        let end = offset
            .checked_add(length)
            .ok_or_else(|| Error::InvalidArgument("exact read range overflows u64".into()))?;
        let context = options
            .credential_context()
            .map_err(Error::InvalidArgument)?;
        let namespace = options
            .namespace_id()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let op = talon_telemetry::Operation::new("talon.read_exact", "internal", options.parent);
        let result = context
            .scope(op.scope(async {
                if length == 0 {
                    return Ok(Vec::new());
                }
                let stat = match known_stat {
                    Some(stat) => stat.clone(),
                    None => self.stat_inner(object, &namespace).await?,
                };
                if end > stat.size || stat.version.trim().is_empty() {
                    return Err(Error::InvalidArgument(
                        "exact read exceeds object size or has an empty version".into(),
                    ));
                }
                let mut bytes = vec![0; length as usize];
                if stat.size < talon_core::MAX_EXACT_READ_LEN {
                    self.read_into_resolved(object, offset, &mut bytes, &stat, &namespace, true)
                        .await?;
                    return Ok(bytes);
                }
                let _permit = self
                    .block_read_permits
                    .acquire()
                    .await
                    .expect("client never closes its read budget");
                let block = talon_core::BlockId::new(
                    object.clone(),
                    offset,
                    length as u32,
                    Version::new(stat.version),
                );
                self.reader
                    .read_exact_block_into(&block, 0, &mut bytes, stat.size, &namespace)
                    .await?;
                Ok(bytes)
            }))
            .await;
        op.outcome(if result.is_ok() { "success" } else { "error" });
        result
    }

    async fn read_inner(
        &self,
        object: &ObjectId,
        offset: u64,
        length: Option<u64>,
        known_stat: Option<&ObjectStat>,
        namespace: &talon_core::NamespaceId,
    ) -> Result<Vec<u8>, Error> {
        if length == Some(0) {
            return Ok(Vec::new());
        }
        let stat = match known_stat {
            Some(stat) => stat.clone(),
            None => self.stat_inner(object, namespace).await?,
        };
        let requested = length.unwrap_or_else(|| stat.size.saturating_sub(offset));
        let planned = requested.min(stat.size.saturating_sub(offset));
        let planned = usize::try_from(planned).map_err(|_| {
            Error::InvalidArgument("planned read length does not fit in usize".into())
        })?;
        // Byte-vector allocations cannot exceed isize::MAX even when usize is wider.
        if planned > isize::MAX as usize {
            return Err(Error::InvalidArgument(
                "planned read length exceeds Vec capacity".into(),
            ));
        }
        if planned == 0 {
            return Ok(Vec::new());
        }

        let mut bytes = vec![0_u8; planned];
        let written = self
            .read_into_resolved(object, offset, &mut bytes, &stat, namespace, false)
            .await?;
        bytes.truncate(written);
        Ok(bytes)
    }

    /// Read an object range into a caller-owned buffer.
    ///
    /// `known_stat` has the same exact-version semantics as [`read`](Self::read).
    /// Implicit stat and block RPCs share the request's credential and trace context.
    pub async fn read_into(
        &self,
        object: &ObjectId,
        offset: u64,
        dst: &mut [u8],
        known_stat: Option<&ObjectStat>,
        options: &crate::RequestOptions<'_>,
    ) -> Result<usize, Error> {
        let context = options
            .credential_context()
            .map_err(Error::InvalidArgument)?;
        let namespace = options
            .namespace_id()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let op = talon_telemetry::Operation::new("talon.read", "internal", options.parent);
        let result = context
            .scope(op.scope(self.read_into_inner(object, offset, dst, known_stat, &namespace)))
            .await;
        op.outcome(if result.is_ok() { "success" } else { "error" });
        result
    }

    async fn read_into_inner(
        &self,
        object: &ObjectId,
        offset: u64,
        dst: &mut [u8],
        known_stat: Option<&ObjectStat>,
        namespace: &talon_core::NamespaceId,
    ) -> Result<usize, Error> {
        if dst.is_empty() {
            return Ok(0);
        }
        let stat = match known_stat {
            Some(stat) => stat.clone(),
            None => self.stat_inner(object, namespace).await?,
        };
        self.read_into_resolved(object, offset, dst, &stat, namespace, false)
            .await
    }

    async fn read_into_resolved(
        &self,
        object: &ObjectId,
        offset: u64,
        dst: &mut [u8],
        stat: &ObjectStat,
        namespace: &talon_core::NamespaceId,
        exact: bool,
    ) -> Result<usize, Error> {
        let requested = u64::try_from(dst.len())
            .map_err(|_| Error::InvalidArgument("destination length does not fit in u64".into()))?;
        if stat.version.trim().is_empty() {
            return Err(Error::InvalidArgument(
                "object version must be non-empty".into(),
            ));
        }
        let version = Version::new(stat.version.as_str());
        let planned_len = requested.min(stat.size.saturating_sub(offset)) as usize;
        let mut plan = iter_read(
            object,
            offset,
            requested,
            self.block_size,
            &version,
            stat.size,
        );
        talon_telemetry::record("talon.range.offset", offset);
        talon_telemetry::record("talon.range.length", planned_len as u64);
        let blocks = if planned_len == 0 {
            0
        } else {
            (offset % u64::from(self.block_size) + planned_len as u64)
                .div_ceil(u64::from(self.block_size))
        };
        talon_telemetry::record("talon.read.planned_blocks", blocks);
        if planned_len == 0 {
            return Ok(0);
        }
        let mut pending = FuturesUnordered::new();
        let mut rest = &mut dst[..planned_len];
        for segment in plan.by_ref().take(MAX_CONCURRENT_BLOCK_READS_PER_READ) {
            let (chunk, tail) = rest.split_at_mut(segment.len as usize);
            rest = tail;
            pending.push(read_segment_into(
                &self.reader,
                &self.block_read_permits,
                segment,
                chunk,
                stat.size,
                namespace,
                exact,
            ));
        }

        let mut written = 0;
        while let Some(result) = pending.next().await {
            written += result?;
            if let Some(segment) = plan.next() {
                let (chunk, tail) = rest.split_at_mut(segment.len as usize);
                rest = tail;
                pending.push(read_segment_into(
                    &self.reader,
                    &self.block_read_permits,
                    segment,
                    chunk,
                    stat.size,
                    namespace,
                    exact,
                ));
            }
        }
        Ok(written)
    }
}

async fn read_segment_into(
    reader: &BlockReader,
    permits: &Semaphore,
    segment: BlockSegment,
    dst: &mut [u8],
    object_len: u64,
    namespace: &talon_core::NamespaceId,
    exact: bool,
) -> Result<usize, Error> {
    let _permit = permits
        .acquire()
        .await
        .expect("client never closes its read budget");
    if exact {
        return reader
            .read_exact_block_into(
                &segment.block,
                segment.offset_in_block,
                dst,
                object_len,
                namespace,
            )
            .await
            .map_err(Error::from);
    }
    reader
        .read_versioned_block_into(
            &segment.block,
            segment.offset_in_block,
            dst,
            object_len,
            namespace,
        )
        .await
        .map_err(Error::from)
}

/// Parse a `scheme://bucket/key` URI into an object id.
pub fn parse_uri(uri: &str) -> Result<ObjectId, Error> {
    let (scheme, rest) = uri
        .split_once("://")
        .ok_or_else(|| UriError::MissingScheme {
            uri: uri.to_string(),
        })?;
    let backend = scheme.parse().map_err(|_| UriError::UnknownScheme {
        scheme: scheme.to_string(),
    })?;
    let (bucket, key) = rest.split_once('/').ok_or_else(|| UriError::MissingKey {
        uri: uri.to_string(),
        scheme: scheme.to_string(),
    })?;
    if bucket.is_empty() {
        return Err(UriError::EmptyBucket {
            uri: uri.to_string(),
        }
        .into());
    }
    if key.is_empty() {
        return Err(UriError::EmptyKey {
            uri: uri.to_string(),
        }
        .into());
    }
    Ok(ObjectId::new(backend, bucket, key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TraceContext;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use talon_core::{Backend, NodeId, NodeInfo, NodeRole};
    use talon_transport::frame::{FrameHeader, HEADER_LEN};
    use talon_transport::{
        decode_versioned_request, encode_typed_error, response_header_ok, ControlMessage,
        DataErrorCode,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::{Notify, Semaphore};

    #[test]
    fn reusable_options_preserve_independent_namespace_parent_and_broker_choices() {
        let base: RequestOptions<'static> = RequestOptions::default().with_namespace("analytics");
        {
            let trace = TraceContext::from_w3c(
                "00-11111111111111111111111111111111-2222222222222222-01",
                None,
            )
            .unwrap();
            let broker = String::from("request-local");
            // The derived options may borrow short-lived data while the base
            // remains usable after those values have gone out of scope.
            let request = base
                .with_credential_broker(broker.as_str())
                .with_parent(TraceParent::Explicit(&trace));
            assert_eq!(request.credential_broker, Some(broker.as_str()));
            assert_eq!(
                request.namespace_id().unwrap().effective_name(),
                "analytics"
            );
            let other = request.with_namespace("training");
            assert!(
                matches!(other.parent, TraceParent::Explicit(parent) if std::ptr::eq(parent, &trace))
            );
            assert_eq!(other.namespace_id().unwrap().effective_name(), "training");
            assert_eq!(other.credential_broker, Some(broker.as_str()));
            let root = other.with_parent(TraceParent::Root);
            assert!(matches!(root.parent, TraceParent::Root));
            assert_eq!(root.namespace_id().unwrap().effective_name(), "training");
            assert_eq!(root.credential_broker, Some(broker.as_str()));
            let cleared = root.with_credential_broker(None);
            assert!(cleared.credential_broker.is_none());
            assert!(matches!(cleared.parent, TraceParent::Root));
            assert_eq!(cleared.namespace_id().unwrap().effective_name(), "training");
        }
        assert!(matches!(base.parent, TraceParent::Inherit));
        assert!(base.credential_broker.is_none());
        assert_eq!(base.namespace_id().unwrap().effective_name(), "analytics");
        assert_eq!(
            base.with_namespace("default").namespace_id().unwrap(),
            talon_core::NamespaceId::Unattributed
        );
    }

    #[tokio::test]
    async fn namespace_reaches_metadata_reads_and_loads_after_socket_reuse() {
        use talon_transport::{codec, envelope, MsgType};
        // Closing each connection after a reply also exercises the stale pooled
        // socket retry, where dropping namespace would cross cache boundaries.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let recorded = Arc::new(std::sync::Mutex::new(Vec::new()));
        let received = recorded.clone();
        let server_addr = addr.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let received = received.clone();
                let worker_addr = server_addr.clone();
                tokio::spawn(async move {
                    let mut bytes = [0; HEADER_LEN];
                    if socket.read_exact(&mut bytes).await.is_err() {
                        return;
                    }
                    let header = FrameHeader::decode(&bytes).unwrap();
                    let mut payload = vec![0; header.length as usize];
                    socket.read_exact(&mut payload).await.unwrap();
                    let (metadata, _) = envelope::decode(&header, &payload).unwrap();
                    let mut namespace = metadata
                        .namespace
                        .unwrap_or_default()
                        .effective_name()
                        .to_owned();
                    let mut frame = bytes.to_vec();
                    frame.extend_from_slice(&payload);
                    let (operation, response) = match header.msg_type {
                        MsgType::Control => {
                            let (_, message) = codec::decode_request(&frame).unwrap();
                            let (operation, reply) = match message {
                                ControlMessage::MembershipQuery {} => (
                                    "membership",
                                    membership_fixture::plain(vec![NodeInfo {
                                        id: NodeId::new("worker"),
                                        address: worker_addr,
                                        role: NodeRole::Worker,
                                    }]),
                                ),
                                ControlMessage::StatObject { .. } => (
                                    "stat",
                                    ControlMessage::ObjectStat {
                                        size: 8,
                                        version: "v1".into(),
                                    },
                                ),
                                ControlMessage::ListObjects { .. } => {
                                    ("list", ControlMessage::ObjectList { entries: vec![] })
                                }
                                ControlMessage::LoadBlock { .. } => (
                                    "load",
                                    ControlMessage::Ack {
                                        ok: true,
                                        detail: None,
                                    },
                                ),
                                ControlMessage::BatchLoad { .. } => (
                                    "batch",
                                    ControlMessage::BatchLoadResult { failures: vec![] },
                                ),
                                other => panic!("unexpected request: {other:?}"),
                            };
                            (operation, codec::encode(header.request_id, &reply).unwrap())
                        }
                        MsgType::GetVersionedRange | MsgType::GetVersionedRangeNamespace => {
                            let request = if header.msg_type == MsgType::GetVersionedRangeNamespace
                            {
                                let (_, scoped) =
                                    talon_transport::decode_versioned_namespace_request(&frame)
                                        .unwrap();
                                namespace = scoped.namespace.effective_name().to_owned();
                                scoped.request
                            } else {
                                talon_transport::decode_versioned_request(&frame).unwrap().1
                            };
                            assert_eq!(request.version.as_str(), "v1");
                            let request = request.request;
                            let mut response =
                                response_header_ok(header.request_id, request.len as u32).to_vec();
                            let marker = match namespace.as_str() {
                                "analytics" => 16,
                                "training" => 32,
                                "default" => 0,
                                other => panic!("unexpected namespace: {other}"),
                            };
                            response.extend(
                                (request.offset..request.offset + request.len)
                                    .map(|i| i as u8 + marker),
                            );
                            ("read", response)
                        }
                        other => panic!("unexpected frame: {other:?}"),
                    };
                    received.lock().unwrap().push((
                        operation,
                        namespace,
                        header.version,
                        header.msg_type,
                    ));
                    socket.write_all(&response).await.unwrap();
                });
            }
        });
        let client = ClientBuilder::default()
            .with_coordinator(&addr)
            .with_block_size(8)
            .build()
            .unwrap();
        let object = parse_uri("s3://bucket/key").unwrap();
        for selected in [
            None,
            Some("analytics"),
            Some("training"),
            Some("default"),
            None,
        ] {
            recorded.lock().unwrap().clear();
            let mut options = crate::RequestOptions::default();
            if let Some(name) = selected {
                options = options.with_namespace(name);
            }
            let marker = match selected {
                Some("analytics") => 16,
                Some("training") => 32,
                _ => 0,
            };
            let stat = client.stat(&object, &options).await.unwrap();
            assert_eq!(
                client.read(&object, 0, None, None, &options).await.unwrap(),
                (0..8).map(|i| i + marker).collect::<Vec<_>>()
            );
            let mut dst = [0; 4];
            assert_eq!(
                client
                    .clone()
                    .read_into(&object, 2, &mut dst, Some(&stat), &options)
                    .await
                    .unwrap(),
                4
            );
            assert_eq!(dst, [2 + marker, 3 + marker, 4 + marker, 5 + marker]);
            assert!(client.list("s3/bucket", &options).await.unwrap().is_empty());
            assert_eq!(
                client
                    .load(&object, &Version::new("v1"), 8, &options)
                    .await
                    .unwrap()
                    .blocks,
                1
            );
            assert_eq!(
                client
                    .batch_load(
                        &[LoadRequest {
                            object: object.clone(),
                            version: Version::new("v1"),
                            size: 8
                        }],
                        &options
                    )
                    .await
                    .unwrap()[0]
                    .blocks,
                1
            );
            let received = recorded.lock().unwrap();
            for operation in ["stat", "list", "read", "load", "batch"] {
                assert!(
                    received.iter().any(|entry| entry.0 == operation),
                    "missing {operation}"
                );
            }
            for (operation, name, version, kind) in received.iter() {
                if *operation == "membership" {
                    assert_eq!(
                        name, "default",
                        "discovery must remain independent of request namespaces"
                    );
                    continue;
                }
                assert_eq!(name, selected.unwrap_or("default"), "{operation}");
                if selected.is_none() || selected == Some("default") {
                    assert!(*version < 3, "default must retain the legacy protocol");
                    assert_ne!(*kind, MsgType::GetVersionedRangeNamespace);
                }
            }
        }
        let a = crate::RequestOptions::default().with_namespace("analytics");
        let b = crate::RequestOptions::default().with_namespace("training");
        let default_options = crate::RequestOptions::default();
        let (a, b, default) = tokio::join!(
            client.read(&object, 0, Some(4), None, &a),
            client.read(&object, 0, Some(4), None, &b),
            client.read(&object, 0, Some(4), None, &default_options),
        );
        assert_eq!(a.unwrap(), vec![16, 17, 18, 19]);
        assert_eq!(b.unwrap(), vec![32, 33, 34, 35]);
        assert_eq!(default.unwrap(), vec![0, 1, 2, 3]);
        drop(client);
        server.abort();
    }

    #[tokio::test]
    async fn invalid_request_namespace_is_rejected_even_for_empty_operations() {
        let client = ClientBuilder::default()
            .with_coordinator("127.0.0.1:1")
            .build()
            .unwrap();
        let object = parse_uri("s3://bucket/key").unwrap();
        for name in [
            "",
            ".",
            "..",
            "a/b",
            "a b",
            "中文",
            "worker_identity",
            ".worker.lock",
            &"a".repeat(256),
        ] {
            let options = crate::RequestOptions::default().with_namespace(name);
            assert!(matches!(
                client.stat(&object, &options).await,
                Err(Error::InvalidArgument(_))
            ));
            assert!(matches!(
                client.read(&object, 0, Some(0), None, &options).await,
                Err(Error::InvalidArgument(_))
            ));
            assert!(matches!(
                client.read_into(&object, 0, &mut [], None, &options).await,
                Err(Error::InvalidArgument(_))
            ));
            assert!(matches!(
                client.list("s3/bucket", &options).await,
                Err(Error::InvalidArgument(_))
            ));
            assert!(matches!(
                client.load(&object, &Version::new("v1"), 0, &options).await,
                Err(crate::LoadError::InvalidArgument(_))
            ));
            assert!(matches!(
                client.batch_load(&[], &options).await,
                Err(crate::LoadError::InvalidArgument(_))
            ));
        }
    }

    async fn mock_coordinator() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut header_bytes = [0_u8; HEADER_LEN];
                    socket.read_exact(&mut header_bytes).await.unwrap();
                    let header = FrameHeader::decode(&header_bytes).unwrap();
                    let mut payload = vec![0_u8; header.length as usize];
                    socket.read_exact(&mut payload).await.unwrap();
                    let mut frame = header_bytes.to_vec();
                    frame.extend_from_slice(&payload);
                    let (_, request) = talon_transport::decode(&frame).unwrap();
                    let response = match request {
                        ControlMessage::MembershipQuery {} => membership_fixture::plain(vec![]),
                        ControlMessage::StatObject { .. } => ControlMessage::ObjectStat {
                            size: 8192,
                            version: "test-version".into(),
                        },
                        ControlMessage::ListObjects { prefix } => {
                            assert_eq!(prefix, "s3/bucket/data");
                            ControlMessage::ObjectList {
                                entries: vec![ObjectEntry {
                                    path: "s3/bucket/data/a.parquet".into(),
                                    size: 17,
                                }],
                            }
                        }
                        other => panic!("unexpected request: {other:?}"),
                    };
                    socket
                        .write_all(&talon_transport::encode(0, &response).unwrap())
                        .await
                        .unwrap();
                });
            }
        });
        addr
    }

    async fn mock_worker(size: u64) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut header_bytes = [0_u8; HEADER_LEN];
                    if socket.read_exact(&mut header_bytes).await.is_err() {
                        return;
                    }
                    let header = FrameHeader::decode(&header_bytes).unwrap();
                    let mut payload = vec![0_u8; header.length as usize];
                    socket.read_exact(&mut payload).await.unwrap();
                    let mut frame = header_bytes.to_vec();
                    frame.extend_from_slice(&payload);
                    let (_, versioned) =
                        if header.msg_type == talon_transport::MsgType::GetExactRange {
                            talon_transport::data::decode_exact_request(&frame).unwrap()
                        } else {
                            decode_versioned_request(&frame).unwrap()
                        };
                    assert_eq!(versioned.version, Version::new("test-version"));
                    assert_eq!(versioned.object_len, size);
                    let request = versioned.request;
                    let bytes: Vec<u8> = (0..request.len)
                        .map(|index| ((request.offset + index) % 251) as u8)
                        .collect();
                    let mut response = response_header_ok(0, bytes.len() as u32).to_vec();
                    response.extend_from_slice(&bytes);
                    socket.write_all(&response).await.unwrap();
                });
            }
        });
        addr
    }

    async fn mock_short_worker() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut header_bytes = [0_u8; HEADER_LEN];
                    if socket.read_exact(&mut header_bytes).await.is_err() {
                        return;
                    }
                    let header = FrameHeader::decode(&header_bytes).unwrap();
                    let mut payload = vec![0_u8; header.length as usize];
                    socket.read_exact(&mut payload).await.unwrap();
                    let mut frame = header_bytes.to_vec();
                    frame.extend_from_slice(&payload);
                    let (_, versioned) = decode_versioned_request(&frame).unwrap();
                    assert_eq!(versioned.version, Version::new("test-version"));
                    let request = versioned.request;
                    let short_len = request.len.saturating_sub(1) as usize;
                    let mut response = response_header_ok(0, short_len as u32).to_vec();
                    response.extend_from_slice(&vec![0_u8; short_len]);
                    socket.write_all(&response).await.unwrap();
                });
            }
        });
        addr
    }

    async fn mock_delayed_worker(
        second_block_started: Arc<Notify>,
        release_first_block: Arc<Notify>,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let second_block_started = Arc::clone(&second_block_started);
                let release_first_block = Arc::clone(&release_first_block);
                tokio::spawn(async move {
                    let mut header_bytes = [0_u8; HEADER_LEN];
                    if socket.read_exact(&mut header_bytes).await.is_err() {
                        return;
                    }
                    let header = FrameHeader::decode(&header_bytes).unwrap();
                    let mut payload = vec![0_u8; header.length as usize];
                    socket.read_exact(&mut payload).await.unwrap();
                    let mut frame = header_bytes.to_vec();
                    frame.extend_from_slice(&payload);
                    let (_, versioned) = decode_versioned_request(&frame).unwrap();
                    assert_eq!(versioned.version, Version::new("test-version"));
                    let request = versioned.request;
                    if request.offset < 8 {
                        release_first_block.notified().await;
                    } else {
                        second_block_started.notify_one();
                    }
                    let bytes: Vec<u8> = (0..request.len)
                        .map(|index| ((request.offset + index) % 251) as u8)
                        .collect();
                    let mut response = response_header_ok(0, bytes.len() as u32).to_vec();
                    response.extend_from_slice(&bytes);
                    socket.write_all(&response).await.unwrap();
                });
            }
        });
        addr
    }

    async fn mock_failure_worker(
        stalled_block_started: Arc<Notify>,
        stalled_block_disconnected: Arc<Notify>,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let stalled_block_started = Arc::clone(&stalled_block_started);
                let stalled_block_disconnected = Arc::clone(&stalled_block_disconnected);
                tokio::spawn(async move {
                    let mut header_bytes = [0_u8; HEADER_LEN];
                    if socket.read_exact(&mut header_bytes).await.is_err() {
                        return;
                    }
                    let header = FrameHeader::decode(&header_bytes).unwrap();
                    let mut payload = vec![0_u8; header.length as usize];
                    socket.read_exact(&mut payload).await.unwrap();
                    let mut frame = header_bytes.to_vec();
                    frame.extend_from_slice(&payload);
                    let (_, versioned) = decode_versioned_request(&frame).unwrap();
                    assert_eq!(versioned.version, Version::new("test-version"));
                    let request = versioned.request;
                    if request.offset < 8 {
                        stalled_block_started.notify_one();
                        let mut byte = [0_u8; 1];
                        if socket.read(&mut byte).await.unwrap() == 0 {
                            stalled_block_disconnected.notify_one();
                        }
                    } else {
                        stalled_block_started.notified().await;
                        socket
                            .write_all(&encode_typed_error(
                                0,
                                DataErrorCode::InvalidRequest,
                                "injected block failure",
                            ))
                            .await
                            .unwrap();
                    }
                });
            }
        });
        addr
    }

    async fn mock_read_coordinator(
        worker_addr: String,
        size: u64,
        stat_calls: Arc<AtomicUsize>,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let worker_addr = worker_addr.clone();
                let stat_calls = Arc::clone(&stat_calls);
                tokio::spawn(async move {
                    let mut header_bytes = [0_u8; HEADER_LEN];
                    if socket.read_exact(&mut header_bytes).await.is_err() {
                        return;
                    }
                    let header = FrameHeader::decode(&header_bytes).unwrap();
                    let mut payload = vec![0_u8; header.length as usize];
                    socket.read_exact(&mut payload).await.unwrap();
                    let mut frame = header_bytes.to_vec();
                    frame.extend_from_slice(&payload);
                    let (_, request) = talon_transport::decode(&frame).unwrap();
                    let response = match request {
                        ControlMessage::StatObject { .. } => {
                            stat_calls.fetch_add(1, Ordering::SeqCst);
                            ControlMessage::ObjectStat {
                                size,
                                version: "test-version".into(),
                            }
                        }
                        ControlMessage::MembershipQuery {} => {
                            membership_fixture::zoned(vec![talon_transport::ZonedNodeInfo {
                                info: NodeInfo {
                                    id: NodeId::new("worker-a"),
                                    address: worker_addr,
                                    role: NodeRole::Worker,
                                },
                                zone: None,
                            }])
                        }
                        other => panic!("unexpected request: {other:?}"),
                    };
                    socket
                        .write_all(&talon_transport::encode(0, &response).unwrap())
                        .await
                        .unwrap();
                });
            }
        });
        addr
    }

    async fn mock_bounded_worker(
        active: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
        started: Arc<AtomicUsize>,
        started_notify: Arc<Notify>,
        release: Arc<Semaphore>,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let active = Arc::clone(&active);
                let peak = Arc::clone(&peak);
                let started = Arc::clone(&started);
                let started_notify = Arc::clone(&started_notify);
                let release = Arc::clone(&release);
                tokio::spawn(async move {
                    loop {
                        let mut header_bytes = [0_u8; HEADER_LEN];
                        if socket.read_exact(&mut header_bytes).await.is_err() {
                            return;
                        }
                        let header = FrameHeader::decode(&header_bytes).unwrap();
                        let mut payload = vec![0_u8; header.length as usize];
                        socket.read_exact(&mut payload).await.unwrap();
                        let mut frame = header_bytes.to_vec();
                        frame.extend_from_slice(&payload);
                        let (_, request) = decode_versioned_request(&frame).unwrap();
                        assert_eq!(request.version.0.as_str(), "test-version");
                        let request = request.request;

                        let active_now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(active_now, Ordering::SeqCst);
                        started.fetch_add(1, Ordering::SeqCst);
                        started_notify.notify_waiters();
                        release.acquire().await.unwrap().forget();

                        let bytes: Vec<u8> = (0..request.len)
                            .map(|index| ((request.offset + index) % 251) as u8)
                            .collect();
                        let mut response = response_header_ok(0, bytes.len() as u32).to_vec();
                        response.extend_from_slice(&bytes);
                        active.fetch_sub(1, Ordering::SeqCst);
                        socket.write_all(&response).await.unwrap();
                    }
                });
            }
        });
        addr
    }

    async fn wait_for_started(started: &AtomicUsize, notify: &Notify, target: usize) {
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if started.load(Ordering::SeqCst) >= target {
                return;
            }
            tokio::time::timeout(Duration::from_secs(2), notified)
                .await
                .expect("worker requests did not start");
        }
    }

    async fn read_client(size: u64) -> (Client, Arc<AtomicUsize>) {
        let worker = mock_worker(size).await;
        let stat_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = mock_read_coordinator(worker, size, Arc::clone(&stat_calls)).await;
        (
            ClientBuilder::default()
                .with_coordinator(coordinator)
                .with_block_size(8)
                .build()
                .unwrap(),
            stat_calls,
        )
    }

    #[tokio::test]
    async fn exact_read_rejects_oversize_and_overflow_before_stat() {
        let (client, stats) = read_client(2 << 20).await;
        let object = parse_uri("s3://bucket/object").unwrap();
        let options = RequestOptions::default();
        for (offset, len) in [(0, (1 << 20) + 1), (u64::MAX, 1)] {
            assert!(matches!(
                client
                    .read_exact(&object, offset, len, None, &options)
                    .await,
                Err(Error::InvalidArgument(_))
            ));
        }
        assert!(client
            .read_exact(&object, 0, 0, None, &options)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(stats.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn exact_read_keeps_exact_rpc_and_worker_errors_for_all_object_sizes() {
        for size in [(1 << 20) - 1, 1 << 20, (1 << 20) + 1] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let worker = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                for (named, reject) in [(true, false), (false, false), (false, true)] {
                    let mut header = [0; HEADER_LEN];
                    socket.read_exact(&mut header).await.unwrap();
                    let h = FrameHeader::decode(&header).unwrap();
                    let mut frame = header.to_vec();
                    frame.resize(HEADER_LEN + h.length as usize, 0);
                    socket.read_exact(&mut frame[HEADER_LEN..]).await.unwrap();
                    let request = match named {
                        true => {
                            let (_, scoped) =
                                talon_transport::data::decode_exact_namespace_request(&frame)
                                    .unwrap();
                            assert_eq!(
                                scoped.namespace,
                                talon_core::NamespaceId::named("analytics")
                            );
                            scoped.request
                        }
                        false => {
                            talon_transport::data::decode_exact_request(&frame)
                                .unwrap()
                                .1
                        }
                    };
                    assert_eq!(request.version, Version::new("test-version"));
                    assert_eq!(request.object_len, size);
                    assert_eq!((request.request.offset, request.request.len), (7, 33));
                    if reject {
                        socket
                            .write_all(&talon_transport::data::encode_typed_error(
                                h.request_id,
                                talon_transport::DataErrorCode::Internal,
                                "exact reads require small-object storage to be enabled",
                            ))
                            .await
                            .unwrap();
                        continue;
                    }
                    socket
                        .write_all(&response_header_ok(h.request_id, 33))
                        .await
                        .unwrap();
                    socket.write_all(&[42; 33]).await.unwrap();
                }
            });
            let stats = Arc::new(AtomicUsize::new(0));
            let coordinator = mock_read_coordinator(worker, size, stats.clone()).await;
            let client = ClientBuilder::default()
                .with_coordinator(coordinator)
                .with_block_size(2 << 20)
                .build()
                .unwrap();
            let object = parse_uri("s3://bucket/object").unwrap();
            let stat = ObjectStat {
                size,
                version: "test-version".into(),
            };
            let options = RequestOptions::default().with_namespace("analytics");
            assert_eq!(
                client
                    .read_exact(&object, 7, 33, Some(&stat), &options)
                    .await
                    .unwrap(),
                [42; 33]
            );
            assert_eq!(stats.load(Ordering::SeqCst), 0);
            assert!(matches!(
                client
                    .read_exact(&object, size, 1, Some(&stat), &options)
                    .await,
                Err(Error::InvalidArgument(_))
            ));
            let invalid = ObjectStat {
                size,
                version: String::new(),
            };
            assert!(matches!(
                client
                    .read_exact(&object, 7, 33, Some(&invalid), &options)
                    .await,
                Err(Error::InvalidArgument(_))
            ));
            assert_eq!(
                client
                    .read_exact(&object, 7, 33, None, &RequestOptions::default())
                    .await
                    .unwrap(),
                [42; 33]
            );
            assert_eq!(stats.load(Ordering::SeqCst), 1);
            let error = client
                .read_exact(&object, 7, 33, Some(&stat), &RequestOptions::default())
                .await
                .unwrap_err();
            assert!(error
                .to_string()
                .contains("exact reads require small-object storage to be enabled"));
            assert_eq!(stats.load(Ordering::SeqCst), 1);
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn exact_read_small_object_can_cross_ordinary_blocks() {
        let (client, stats) = read_client(20).await;
        let object = parse_uri("s3://bucket/object").unwrap();
        let bytes = client
            .read_exact(&object, 6, 10, None, &RequestOptions::default())
            .await
            .unwrap();
        assert_eq!(bytes, (6..16).collect::<Vec<u8>>());
        assert_eq!(stats.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn exact_read_uses_one_rpc_across_blocks_with_namespace_and_version() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let worker = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            for (offset, length, named) in [(7, 33, true), (7, 1 << 20, true), (15, 45, false)] {
                let mut header = [0; HEADER_LEN];
                socket.read_exact(&mut header).await.unwrap();
                let h = FrameHeader::decode(&header).unwrap();
                let mut frame = header.to_vec();
                frame.resize(HEADER_LEN + h.length as usize, 0);
                socket.read_exact(&mut frame[HEADER_LEN..]).await.unwrap();
                let request = if named {
                    let (_, scoped) =
                        talon_transport::data::decode_exact_namespace_request(&frame).unwrap();
                    assert_eq!(
                        scoped.namespace,
                        talon_core::NamespaceId::named("analytics")
                    );
                    scoped.request
                } else {
                    talon_transport::data::decode_exact_request(&frame)
                        .unwrap()
                        .1
                };
                assert_eq!(request.version, Version::new("test-version"));
                assert_eq!(request.object_len, 2 << 20);
                assert_eq!(
                    (request.request.offset, request.request.len),
                    (offset, length)
                );
                let bytes: Vec<_> = (offset..offset + length).map(|i| (i % 251) as u8).collect();
                socket
                    .write_all(&response_header_ok(h.request_id, bytes.len() as u32))
                    .await
                    .unwrap();
                socket.write_all(&bytes).await.unwrap();
            }
        });
        let stats = Arc::new(AtomicUsize::new(0));
        let coordinator = mock_read_coordinator(worker, 2 << 20, stats.clone()).await;
        let client = ClientBuilder::default()
            .with_coordinator(coordinator)
            .with_block_size(8)
            .build()
            .unwrap();
        let object = parse_uri("s3://bucket/object").unwrap();
        let stat = ObjectStat {
            size: 2 << 20,
            version: "test-version".into(),
        };
        let options = RequestOptions::default().with_namespace("analytics");
        for length in [33, 1 << 20] {
            let bytes = client
                .read_exact(&object, 7, length, Some(&stat), &options)
                .await
                .unwrap();
            assert_eq!(
                bytes,
                (7..7 + length).map(|i| (i % 251) as u8).collect::<Vec<_>>()
            );
        }
        assert!(matches!(
            client
                .read_exact(&object, stat.size, 1, Some(&stat), &options)
                .await,
            Err(Error::InvalidArgument(_))
        ));
        assert_eq!(stats.load(Ordering::SeqCst), 0);
        let implicit = client
            .read_exact(&object, 15, 45, None, &RequestOptions::default())
            .await
            .unwrap();
        assert_eq!(
            implicit,
            (15..60).map(|i| (i % 251) as u8).collect::<Vec<_>>()
        );
        assert_eq!(stats.load(Ordering::SeqCst), 1);
        server.await.unwrap();
    }

    #[test]
    fn parses_supported_object_uris() {
        for (uri, backend) in [
            ("s3://bucket/key", Backend::S3),
            ("gcs://bucket/key", Backend::Gcs),
            ("az://container/a/b.parquet", Backend::Azure),
        ] {
            let object = parse_uri(uri).unwrap();
            assert_eq!(object.backend, backend);
        }
    }

    #[test]
    fn parse_uri_keeps_nested_keys_intact() {
        let object = parse_uri("az://container/a/b/c.parquet").unwrap();

        assert_eq!(object.bucket, "container");
        assert_eq!(object.object_path, "a/b/c.parquet");
    }

    #[test]
    fn parse_uri_rejects_malformed_input_with_a_useful_message() {
        for (uri, expected) in [
            ("bucket/key", "scheme://bucket/key"),
            ("ftp://bucket/key", "unknown backend scheme"),
            ("az://bucket", "missing an object key"),
            ("az:///key", "empty bucket"),
            ("az://bucket/", "empty object key"),
        ] {
            let message = parse_uri(uri).unwrap_err().to_string();
            assert!(
                message.contains(expected),
                "error for {uri:?} should mention {expected:?}, got {message:?}"
            );
        }
    }

    #[test]
    fn build_requires_a_coordinator() {
        let error = ClientBuilder::default()
            .build()
            .err()
            .expect("a coordinator must be provided");
        assert!(matches!(error, Error::InvalidArgument(_)));
        assert!(error.to_string().contains("coordinator"));
    }

    #[test]
    fn build_uses_defaults_and_final_overrides() {
        let default_client = ClientBuilder::default()
            .with_coordinator("127.0.0.1:7000")
            .build()
            .unwrap();
        assert_eq!(default_client.coordinator_addr(), "127.0.0.1:7000");
        assert_eq!(default_client.block_size(), 256 * 1024 * 1024);

        // Setters only collect configuration; validation uses the final values.
        let client = ClientBuilder::default()
            .with_block_size(0)
            .with_max_idle_per_addr(0)
            .with_coordinator("127.0.0.1:7001")
            .with_max_idle_per_addr(1)
            .with_block_size(1024)
            .build()
            .unwrap();
        assert_eq!(client.coordinator_addr(), "127.0.0.1:7001");
        assert_eq!(client.block_size(), 1024);
    }

    #[test]
    fn rejects_zero_block_size() {
        let error = ClientBuilder::default()
            .with_coordinator("127.0.0.1:7000")
            .with_block_size(0)
            .build()
            .err()
            .expect("zero block size must fail");
        assert!(matches!(error, Error::InvalidArgument(_)));
    }

    #[test]
    fn rejects_zero_max_idle_per_addr() {
        let error = ClientBuilder::default()
            .with_coordinator("127.0.0.1:7000")
            .with_max_idle_per_addr(0)
            .build()
            .err()
            .expect("zero idle connection limit must fail");
        assert!(matches!(error, Error::InvalidArgument(_)));
        assert!(error.to_string().contains("max_idle_per_addr"));
    }

    #[tokio::test]
    async fn max_idle_per_addr_controls_coordinator_and_worker_connection_reuse() {
        tokio::time::timeout(Duration::from_secs(10), async {
            for (limit, concurrent, second_batch_accepts) in
                [(None, 10, 12), (Some(1), 3, 5), (Some(12), 14, 16)]
            {
                for worker in [false, true] {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let addr = listener.local_addr().unwrap().to_string();
                    let accepts = Arc::new(AtomicUsize::new(0));
                    // Hold each batch until every request has its own connection.
                    // The idle limit must not cap concurrent requests.
                    let barrier = Arc::new(tokio::sync::Barrier::new(concurrent));
                    let count = Arc::clone(&accepts);
                    let server = tokio::spawn(async move {
                        loop {
                            let (mut socket, _) = listener.accept().await.unwrap();
                            let count = count.clone();
                            let barrier = Arc::clone(&barrier);
                            tokio::spawn(async move {
                                let mut counted = false;
                                loop {
                                    let mut header_bytes = [0_u8; HEADER_LEN];
                                    if socket.read_exact(&mut header_bytes).await.is_err() {
                                        return;
                                    }
                                    let header = FrameHeader::decode(&header_bytes).unwrap();
                                    let mut payload = vec![0_u8; header.length as usize];
                                    socket.read_exact(&mut payload).await.unwrap();
                                    if !worker {
                                        let full =
                                            [header_bytes.as_slice(), payload.as_slice()].concat();
                                        let (_, message) = talon_transport::decode(&full).unwrap();
                                        if matches!(message, ControlMessage::MembershipQuery {}) {
                                            let response = talon_transport::encode(
                                                header.request_id,
                                                &membership_fixture::plain(vec![]),
                                            )
                                            .unwrap();
                                            socket.write_all(&response).await.unwrap();
                                            continue;
                                        }
                                    }
                                    if !counted {
                                        count.fetch_add(1, Ordering::SeqCst);
                                        counted = true;
                                    }
                                    let response = if worker {
                                        let mut frame = header_bytes.to_vec();
                                        frame.extend_from_slice(&payload);
                                        let (_, versioned) =
                                            decode_versioned_request(&frame).unwrap();
                                        assert_eq!(versioned.version, Version::new("test-version"));
                                        let request = versioned.request;
                                        assert_eq!(request.len, 8);
                                        let mut response = response_header_ok(0, 8).to_vec();
                                        response.extend_from_slice(&[7; 8]);
                                        response
                                    } else {
                                        talon_transport::encode(
                                            0,
                                            &ControlMessage::ObjectStat {
                                                size: 8,
                                                version: "test-version".into(),
                                            },
                                        )
                                        .unwrap()
                                    };
                                    barrier.wait().await;
                                    socket.write_all(&response).await.unwrap();
                                }
                            });
                        }
                    });
                    let coordinator = if worker {
                        mock_read_coordinator(addr, 8, Arc::new(AtomicUsize::new(0))).await
                    } else {
                        addr
                    };
                    let builder = ClientBuilder::default()
                        .with_coordinator(coordinator)
                        .with_block_size(1024);
                    let builder = match limit {
                        Some(limit) => builder.with_max_idle_per_addr(limit),
                        None => builder,
                    };
                    let client = builder.build().unwrap();
                    let object = parse_uri("s3://bucket/key").unwrap();
                    let stat = ObjectStat {
                        size: 8,
                        version: "test-version".into(),
                    };
                    for (client, expected_accepts) in
                        [(client.clone(), concurrent), (client, second_batch_accepts)]
                    {
                        futures::future::join_all((0..concurrent).map(|_| async {
                            if worker {
                                assert_eq!(
                                    client
                                        .read(
                                            &object,
                                            0,
                                            Some(8),
                                            Some(&stat),
                                            &crate::RequestOptions::default()
                                        )
                                        .await
                                        .unwrap(),
                                    vec![7; 8]
                                );
                            } else {
                                assert_eq!(
                                    client
                                        .stat(&object, &crate::RequestOptions::default())
                                        .await
                                        .unwrap()
                                        .size,
                                    8
                                );
                            }
                        }))
                        .await;
                        assert_eq!(
                            accepts.load(Ordering::SeqCst),
                            expected_accepts,
                            "worker={worker}, limit={limit:?}"
                        );
                    }
                    server.abort();
                }
            }
        })
        .await
        .expect("idle limit must not block concurrent requests");
    }

    #[tokio::test]
    async fn stat_returns_coordinator_metadata() {
        let client = ClientBuilder::default()
            .with_coordinator(mock_coordinator().await)
            .with_block_size(1024)
            .build()
            .unwrap();

        let stat = client
            .stat(
                &parse_uri("s3://bucket/key").unwrap(),
                &crate::RequestOptions::default(),
            )
            .await
            .unwrap();

        assert_eq!(stat.size, 8192);
        assert_eq!(stat.version, "test-version");
    }

    #[tokio::test]
    async fn list_returns_existing_object_entries() {
        let client = ClientBuilder::default()
            .with_coordinator(mock_coordinator().await)
            .with_block_size(1024)
            .build()
            .unwrap();

        let entries = client
            .list("s3/bucket/data", &crate::RequestOptions::default())
            .await
            .unwrap();

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, "s3/bucket/data/a.parquet");
        assert_eq!(entries[0].size, 17);
    }

    #[tokio::test]
    async fn batch_load_uses_one_worker_frame_for_multiple_files_without_stat() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut header = [0; HEADER_LEN];
            socket.read_exact(&mut header).await.unwrap();
            let parsed = FrameHeader::decode(&header).unwrap();
            let mut frame = header.to_vec();
            frame.resize(HEADER_LEN + parsed.length as usize, 0);
            socket.read_exact(&mut frame[HEADER_LEN..]).await.unwrap();
            let (_, request) = talon_transport::codec::decode_request(&frame).unwrap();
            let ControlMessage::BatchLoad { blocks } = request else {
                panic!("expected one BatchLoad frame");
            };
            assert_eq!(blocks.len(), 3);
            assert_eq!(blocks[0].len, 8);
            assert_eq!(blocks[1].len, 1);
            assert_eq!(blocks[2].len, 3);
            assert_eq!(blocks[0].block.version, Version::new("v1"));
            assert_eq!(blocks[2].block.version, Version::new("v2"));
            socket
                .write_all(
                    &talon_transport::encode(
                        parsed.request_id,
                        &ControlMessage::Ack {
                            ok: true,
                            detail: None,
                        },
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
        });
        let stat_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = mock_read_coordinator(address, 0, stat_calls.clone()).await;
        let client = ClientBuilder::default()
            .with_coordinator(coordinator)
            .with_block_size(8)
            .build()
            .unwrap();
        let results = client
            .batch_load(
                &[
                    LoadRequest {
                        object: parse_uri("s3://bucket/a").unwrap(),
                        version: Version::new("v1"),
                        size: 9,
                    },
                    LoadRequest {
                        object: parse_uri("s3://bucket/b").unwrap(),
                        version: Version::new("v2"),
                        size: 3,
                    },
                ],
                &crate::RequestOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            results,
            [
                crate::LoadResult { size: 9, blocks: 2 },
                crate::LoadResult { size: 3, blocks: 1 }
            ]
        );
        assert_eq!(stat_calls.load(Ordering::SeqCst), 0);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn sdk_zone_options_route_locally_and_fail_without_local_owner() {
        let worker = mock_worker(16).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let coordinator = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let worker = worker.clone();
                tokio::spawn(async move {
                    let mut header = [0; HEADER_LEN];
                    if socket.read_exact(&mut header).await.is_err() {
                        return;
                    }
                    let h = FrameHeader::decode(&header).unwrap();
                    let mut body = vec![0; h.length as usize];
                    socket.read_exact(&mut body).await.unwrap();
                    let reply = membership_fixture::zoned(vec![
                        talon_transport::ZonedNodeInfo {
                            info: NodeInfo {
                                id: NodeId::new("local"),
                                address: "127.0.0.1:0".into(),
                                role: NodeRole::Worker,
                            },
                            zone: Some("a".into()),
                        },
                        talon_transport::ZonedNodeInfo {
                            info: NodeInfo {
                                id: NodeId::new("remote"),
                                address: worker,
                                role: NodeRole::Worker,
                            },
                            zone: Some("b".into()),
                        },
                    ]);
                    let _ = socket
                        .write_all(&talon_transport::encode(0, &reply).unwrap())
                        .await;
                });
            }
        });
        let object = parse_uri("s3://bucket/key").unwrap();
        let stat = ObjectStat {
            size: 16,
            version: "test-version".into(),
        };
        for (zone, succeeds) in [
            (Some("b"), true),
            (Some("a"), false),
            (Some("absent"), false),
            (None, false),
        ] {
            let client = ClientBuilder::default()
                .with_coordinator(&coordinator)
                .with_block_size(16)
                .with_zone_options(crate::ZoneOptions {
                    zone: zone.map(str::to_owned),
                    affinity: true,
                })
                .build()
                .unwrap();
            let result = client
                .read(
                    &object,
                    2,
                    Some(6),
                    Some(&stat),
                    &crate::RequestOptions::default(),
                )
                .await;
            assert_eq!(result.is_ok(), succeeds);
            if succeeds {
                assert_eq!(result.unwrap(), vec![2, 3, 4, 5, 6, 7]);
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn known_stat_skips_coordinator_stat() {
        let (client, stat_calls) = read_client(16).await;
        let object = parse_uri("s3://bucket/key").unwrap();
        let stat = ObjectStat {
            size: 16,
            version: "test-version".into(),
        };

        let bytes = client
            .read(
                &object,
                2,
                Some(6),
                Some(&stat),
                &crate::RequestOptions::default(),
            )
            .await
            .unwrap();

        assert_eq!(bytes, vec![2, 3, 4, 5, 6, 7]);
        assert_eq!(stat_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn missing_stat_is_resolved_once() {
        let (client, stat_calls) = read_client(16).await;
        let object = parse_uri("s3://bucket/key").unwrap();

        let bytes = client
            .read(&object, 0, Some(4), None, &crate::RequestOptions::default())
            .await
            .unwrap();

        assert_eq!(bytes, vec![0, 1, 2, 3]);
        assert_eq!(stat_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn read_to_end_uses_resolved_size() {
        let (client, _) = read_client(10).await;
        let object = parse_uri("s3://bucket/key").unwrap();

        let bytes = client
            .read(&object, 4, None, None, &crate::RequestOptions::default())
            .await
            .unwrap();

        assert_eq!(bytes, vec![4, 5, 6, 7, 8, 9]);
    }

    #[tokio::test]
    async fn allocating_read_rejects_length_above_vec_capacity() {
        let client = ClientBuilder::default()
            .with_coordinator("127.0.0.1:1")
            .with_block_size(8)
            .build()
            .unwrap();
        let object = parse_uri("s3://bucket/key").unwrap();
        let too_large = isize::MAX as u64 + 1;
        let stat = ObjectStat {
            size: too_large,
            version: "test-version".into(),
        };

        let error = client
            .read(
                &object,
                0,
                Some(too_large),
                Some(&stat),
                &crate::RequestOptions::default(),
            )
            .await
            .expect_err("lengths above Vec capacity must be rejected");

        assert!(matches!(error, Error::InvalidArgument(_)));
    }

    #[tokio::test]
    async fn read_into_crossing_eof_returns_short_count() {
        let (client, _) = read_client(10).await;
        let object = parse_uri("s3://bucket/key").unwrap();
        let stat = ObjectStat {
            size: 10,
            version: "test-version".into(),
        };
        let mut dst = [0_u8; 8];

        let written = client
            .read_into(
                &object,
                6,
                &mut dst,
                Some(&stat),
                &crate::RequestOptions::default(),
            )
            .await
            .unwrap();

        assert_eq!(written, 4);
        assert_eq!(&dst[..written], &[6, 7, 8, 9]);
    }

    #[tokio::test]
    async fn empty_reads_do_not_stat_or_fetch() {
        let (client, stat_calls) = read_client(16).await;
        let object = parse_uri("s3://bucket/key").unwrap();
        let mut dst = [];

        assert!(client
            .read(&object, 0, Some(0), None, &crate::RequestOptions::default())
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            client
                .read_into(
                    &object,
                    0,
                    &mut dst,
                    None,
                    &crate::RequestOptions::default()
                )
                .await
                .unwrap(),
            0
        );
        assert_eq!(stat_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multi_block_read_is_concurrent_and_keeps_byte_order() {
        let second_block_started = Arc::new(Notify::new());
        let release_first_block = Arc::new(Notify::new());
        let worker = mock_delayed_worker(
            Arc::clone(&second_block_started),
            Arc::clone(&release_first_block),
        )
        .await;
        let stat_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = mock_read_coordinator(worker, 16, stat_calls).await;
        let client = ClientBuilder::default()
            .with_coordinator(coordinator)
            .with_block_size(8)
            .build()
            .unwrap();
        let object = parse_uri("s3://bucket/key").unwrap();
        let stat = ObjectStat {
            size: 16,
            version: "test-version".into(),
        };
        let read = tokio::spawn(async move {
            client
                .read(
                    &object,
                    6,
                    Some(8),
                    Some(&stat),
                    &crate::RequestOptions::default(),
                )
                .await
        });

        let overlapped =
            tokio::time::timeout(Duration::from_millis(250), second_block_started.notified())
                .await
                .is_ok();
        release_first_block.notify_one();
        let bytes = tokio::time::timeout(Duration::from_secs(2), read)
            .await
            .expect("read did not finish")
            .unwrap()
            .unwrap();

        assert!(
            overlapped,
            "second block did not start while first was pending"
        );
        assert_eq!(bytes, vec![6, 7, 8, 9, 10, 11, 12, 13]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multi_block_read_refills_the_internal_eight_request_window() {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicUsize::new(0));
        let started_notify = Arc::new(Notify::new());
        let release = Arc::new(Semaphore::new(0));
        let worker = mock_bounded_worker(
            Arc::clone(&active),
            Arc::clone(&peak),
            Arc::clone(&started),
            Arc::clone(&started_notify),
            Arc::clone(&release),
        )
        .await;
        let stat_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = mock_read_coordinator(worker, 10, stat_calls).await;
        let client = ClientBuilder::default()
            .with_coordinator(coordinator)
            .with_block_size(1)
            .build()
            .unwrap();
        let object = parse_uri("s3://bucket/key").unwrap();
        let stat = ObjectStat {
            size: 10,
            version: "test-version".into(),
        };
        let read = tokio::spawn(async move {
            client
                .read(
                    &object,
                    0,
                    Some(10),
                    Some(&stat),
                    &crate::RequestOptions::default(),
                )
                .await
        });

        wait_for_started(
            &started,
            &started_notify,
            MAX_CONCURRENT_BLOCK_READS_PER_READ,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            started.load(Ordering::SeqCst),
            MAX_CONCURRENT_BLOCK_READS_PER_READ,
            "a ninth block started before one of the first eight completed"
        );

        release.add_permits(1);
        wait_for_started(&started, &started_notify, 9).await;
        release.add_permits(9);
        let bytes = tokio::time::timeout(Duration::from_secs(2), read)
            .await
            .expect("bounded read did not finish")
            .unwrap()
            .unwrap();

        assert_eq!(bytes, (0_u8..10).collect::<Vec<_>>());
        assert_eq!(started.load(Ordering::SeqCst), 10);
        assert_eq!(peak.load(Ordering::SeqCst), 8);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn aggregate_block_limit_is_shared_by_concurrent_reads() {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicUsize::new(0));
        let started_notify = Arc::new(Notify::new());
        let release = Arc::new(Semaphore::new(0));
        let worker = mock_bounded_worker(
            Arc::clone(&active),
            Arc::clone(&peak),
            Arc::clone(&started),
            Arc::clone(&started_notify),
            Arc::clone(&release),
        )
        .await;
        let stat_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = mock_read_coordinator(worker, 16, stat_calls).await;
        let client = ClientBuilder::default()
            .with_coordinator(coordinator)
            .with_block_size(8)
            .with_max_in_flight_block_reads(1)
            .build()
            .unwrap();
        let object = parse_uri("s3://bucket/key").unwrap();
        let stat = ObjectStat {
            size: 16,
            version: "test-version".into(),
        };

        let first_client = client.clone();
        let first_object = object.clone();
        let first_stat = stat.clone();
        let first = tokio::spawn(async move {
            first_client
                .read(
                    &first_object,
                    0,
                    Some(8),
                    Some(&first_stat),
                    &crate::RequestOptions::default(),
                )
                .await
        });
        let second = tokio::spawn(async move {
            client
                .read(
                    &object,
                    8,
                    Some(8),
                    Some(&stat),
                    &crate::RequestOptions::default(),
                )
                .await
        });

        wait_for_started(&started, &started_notify, 1).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            started.load(Ordering::SeqCst),
            1,
            "a second logical read bypassed the shared aggregate limit"
        );

        release.add_permits(1);
        wait_for_started(&started, &started_notify, 2).await;
        release.add_permits(1);
        let first_bytes = tokio::time::timeout(Duration::from_secs(2), first)
            .await
            .expect("first read did not finish")
            .unwrap()
            .unwrap();
        let second_bytes = tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .expect("second read did not finish")
            .unwrap()
            .unwrap();

        assert_eq!(first_bytes, (0_u8..8).collect::<Vec<_>>());
        assert_eq!(second_bytes, (8_u8..16).collect::<Vec<_>>());
    }

    #[test]
    fn aggregate_budget_validates_capacity_and_clones_share_it() {
        for invalid in [0, usize::MAX] {
            assert!(ClientBuilder::default()
                .with_coordinator("localhost:1")
                .with_max_in_flight_block_reads(invalid)
                .build()
                .is_err());
        }
        let client = ClientBuilder::default()
            .with_coordinator("localhost:1")
            .build()
            .unwrap();
        let clone = client.clone();
        assert!(Arc::ptr_eq(
            &client.block_read_permits,
            &clone.block_read_permits
        ));
        assert_eq!(client.block_read_permits.available_permits(), 1024);
    }

    #[tokio::test]
    async fn cancelling_a_budget_waiter_preserves_capacity() {
        let client = ClientBuilder::default()
            .with_coordinator("localhost:1")
            .with_max_in_flight_block_reads(1)
            .build()
            .unwrap();
        let held = client.block_read_permits.acquire().await.unwrap();
        let object = parse_uri("s3://bucket/key").unwrap();
        let stat = ObjectStat {
            size: 1,
            version: "v1".into(),
        };
        let options = crate::RequestOptions::default();
        let read = client.read(&object, 0, Some(1), Some(&stat), &options);
        assert!(tokio::time::timeout(Duration::from_millis(20), read)
            .await
            .is_err());
        drop(held);
        assert_eq!(client.block_read_permits.available_permits(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn block_failure_drops_the_other_unfinished_read() {
        let stalled_block_started = Arc::new(Notify::new());
        let stalled_block_disconnected = Arc::new(Notify::new());
        let worker = mock_failure_worker(
            Arc::clone(&stalled_block_started),
            Arc::clone(&stalled_block_disconnected),
        )
        .await;
        let stat_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = mock_read_coordinator(worker, 16, stat_calls).await;
        let client = ClientBuilder::default()
            .with_coordinator(coordinator)
            .with_block_size(8)
            .build()
            .unwrap();
        let object = parse_uri("s3://bucket/key").unwrap();
        let stat = ObjectStat {
            size: 16,
            version: "test-version".into(),
        };
        let mut dst = [0_u8; 16];

        let error = client
            .read_into(
                &object,
                0,
                &mut dst,
                Some(&stat),
                &crate::RequestOptions::default(),
            )
            .await
            .expect_err("one failed block must fail the whole read");

        assert!(matches!(error, Error::Block(_)));
        tokio::time::timeout(
            Duration::from_secs(2),
            stalled_block_disconnected.notified(),
        )
        .await
        .expect("unfinished block connection was not cancelled");
        assert_eq!(
            client.block_read_permits.available_permits(),
            DEFAULT_MAX_IN_FLIGHT_BLOCK_READS
        );
    }

    #[tokio::test]
    async fn short_worker_reply_fails_the_whole_read() {
        let worker = mock_short_worker().await;
        let stat_calls = Arc::new(AtomicUsize::new(0));
        let coordinator = mock_read_coordinator(worker, 8, stat_calls).await;
        let client = ClientBuilder::default()
            .with_coordinator(coordinator)
            .with_block_size(8)
            .build()
            .unwrap();
        let object = parse_uri("s3://bucket/key").unwrap();
        let stat = ObjectStat {
            size: 8,
            version: "test-version".into(),
        };
        let mut dst = [0_u8; 8];

        let error = client
            .read_into(
                &object,
                0,
                &mut dst,
                Some(&stat),
                &crate::RequestOptions::default(),
            )
            .await
            .expect_err("short worker reply must fail the whole read");

        assert!(matches!(error, Error::Block(_)));
    }
}
