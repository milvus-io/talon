//! Client-side file prewarm using the read path's cached membership and Maglev table.

use std::collections::HashMap;
use std::time::Duration;

use futures::stream::{self, StreamExt, TryStreamExt};

use crate::{iter_read, BlockReadError, BlockReader, FileView, WorkerLoadError};
use talon_transport::{
    codec::{BATCH_LOAD_BODY_OVERHEAD, MAX_BATCH_LOAD_BLOCKS, MAX_BATCH_LOAD_BYTES},
    LoadBlockRequest,
};

/// Completed prewarm; cache entries remain subject to normal eviction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadResult {
    /// Object length in bytes.
    pub size: u64,
    /// Number of blocks loaded on their primary owners.
    pub blocks: u64,
}

/// One input file that did not complete successfully. Entries use input order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadFailure {
    /// Zero-based input file index; duplicates remain separate entries.
    pub index: usize,
    /// True when completion could not be confirmed (e.g. connection loss).
    pub uncertain: bool,
    /// Diagnostic for a failed or unconfirmed assignment.
    pub error: String,
}

fn record_failure(
    failures: &mut [Option<LoadFailure>],
    index: usize,
    uncertain: bool,
    error: String,
) {
    // A confirmed failed block proves file failure even if other blocks are unknown.
    if failures[index]
        .as_ref()
        .map_or(true, |old| old.uncertain && !uncertain)
    {
        failures[index] = Some(LoadFailure {
            index,
            uncertain,
            error,
        });
    }
}

/// Failures from client-side prewarm. Completed fills remain cached on error.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// At least one file failed or could not be confirmed. Other files completed.
    #[error("batch load incomplete for {} file(s): {source}", failed_files.len())]
    Batch {
        /// Unique input indices in ascending order, including uncertain files.
        failed_files: Vec<LoadFailure>,
        /// First observed cause; per-file diagnostics are in `failed_files`.
        #[source]
        source: Box<LoadError>,
    },
    /// The supplied file coordinates cannot describe a valid load.
    #[error("invalid load request: {0}")]
    InvalidArgument(String),
    /// No usable membership or placement is available.
    #[error("load placement: {0}")]
    Placement(#[from] BlockReadError),
    /// One selected primary could not complete its assignment.
    #[error("worker {worker} failed loading offset {offset}: {source}")]
    Worker {
        /// Selected primary address.
        worker: String,
        /// Offset of the failing block in the object.
        offset: u64,
        /// Worker transport/protocol error or rejection.
        #[source]
        source: WorkerLoadError,
    },
    /// A worker could not complete a batch assignment or exchange.
    #[error("worker {worker} failed batch load: {source}")]
    WorkerBatch {
        /// Selected primary address.
        worker: String,
        /// Transport error or rejection; completed fills remain cached.
        #[source]
        source: WorkerLoadError,
    },
    /// The operation exhausted its overall time budget.
    #[error("load timed out; completed blocks remain cached")]
    Timeout,
    /// Concurrent discovery changed this client's view while it was loading.
    #[error("worker membership changed during load; retry against current placement")]
    MembershipChanged,
}

impl LoadError {
    /// Failed/unconfirmed files for a submitted batch; empty on validation errors.
    pub fn failed_files(&self) -> &[LoadFailure] {
        match self {
            Self::Batch { failed_files, .. } => failed_files,
            _ => &[],
        }
    }
}

fn validate_file(file: &FileView<'_>) -> Result<LoadResult, LoadError> {
    if file.block_size == 0 || file.version.as_str().trim().is_empty() {
        return Err(LoadError::InvalidArgument(
            "non-empty version and non-zero block size required".into(),
        ));
    }
    let bs = u64::from(file.block_size);
    let blocks = file.size.div_ceil(bs);
    if blocks.checked_mul(bs).is_none() {
        return Err(LoadError::InvalidArgument(
            "object extent overflows block addressing".into(),
        ));
    }
    Ok(LoadResult {
        size: file.size,
        blocks,
    })
}

impl BlockReader {
    /// Resolve only the background snapshot; LOAD never initiates discovery I/O.
    async fn with_load_owner<T, F, Fut>(
        &self,
        block: &talon_core::BlockId,
        topology: &std::sync::Arc<talon_core::CachePlacementTable>,
        namespace: &talon_core::NamespaceId,
        send: F,
    ) -> Result<T, LoadError>
    where
        F: FnOnce(crate::WorkerClient) -> Fut,
        Fut: std::future::Future<Output = Result<T, LoadError>>,
    {
        let current = self.membership_snapshot().await?;
        if !std::sync::Arc::ptr_eq(&current.placement, topology) {
            return Err(LoadError::MembershipChanged);
        }
        send(current.owner(block)?.with_namespace(namespace.clone())).await
    }

    /// Warm a file directly on its primary workers using the read placement.
    ///
    /// The namespace scopes this request without changing shared discovery or pools.
    /// The caller supplies version and size, so no HEAD is issued. Membership
    /// discovery reuses the read path's bounded instance cache;
    /// no LOAD is sent to the coordinator. Each load uses one logical topology, at most
    /// eight pending block futures, and a 30-minute overall deadline. Clones
    /// share eight active block requests. Dropping this future stops dispatch;
    /// workers may finish already accepted requests.
    pub async fn load(
        &self,
        file: &FileView<'_>,
        _now_ms: u64,
        namespace: &talon_core::NamespaceId,
    ) -> Result<LoadResult, LoadError> {
        let LoadResult { blocks, .. } = validate_file(file)?;
        if blocks == 0 {
            return Ok(LoadResult { size: 0, blocks: 0 });
        }
        tokio::time::timeout(Duration::from_secs(30 * 60), async {
            let snapshot = self.membership_snapshot().await?;
            if snapshot.placement.worker_count() == 0 {
                return Err(LoadError::Placement(BlockReadError::NoOwners));
            }
            stream::iter(iter_read(
                file.object,
                0,
                file.size,
                file.block_size,
                file.version,
                file.size,
            ))
            .map(|segment| {
                let topology = &snapshot.placement;
                async move {
                    let _permit = self
                        .load_slots
                        .acquire()
                        .await
                        .expect("load semaphore is never closed");
                    let block = &segment.block;
                    self.with_load_owner(block, topology, namespace, |client| async move {
                        client
                            .load_block(block, u64::from(segment.len))
                            .await
                            .map_err(|source| LoadError::Worker {
                                worker: client.addr().into(),
                                offset: block.offset,
                                source,
                            })
                    })
                    .await
                }
            })
            .buffer_unordered(8)
            .try_for_each(|()| async { Ok(()) })
            .await?;
            // Do not contact discovery just to acknowledge success. This checks
            // changes observed by concurrent operations on the shared client.
            if self.membership.last_good().is_some_and(|current| {
                !std::sync::Arc::ptr_eq(&current.placement, &snapshot.placement)
            }) {
                return Err(LoadError::MembershipChanged);
            }
            Ok(LoadResult {
                size: file.size,
                blocks,
            })
        })
        .await
        .map_err(|_| LoadError::Timeout)?
    }

    /// Prewarm multiple files using protocol-level batches grouped by primary.
    /// One frame carries up to 1024 assignments within the control-frame byte
    /// limit (including tracing overhead), with indexed failures in the reply.
    /// Results follow input order, including empty files and duplicates. One
    /// logical topology and 30-minute deadline cover the entire call. Instance
    /// discovery is maintained by the background thread, independently of dispatch.
    /// Single and batch loads share eight active RPCs. Individual failures do not
    /// cancel other files. Errors report failed/unconfirmed file indices. This is not atomic.
    /// The namespace applies to every file in this batch only.
    pub async fn batch_load(
        &self,
        files: &[FileView<'_>],
        _now_ms: u64,
        namespace: &talon_core::NamespaceId,
    ) -> Result<Vec<LoadResult>, LoadError> {
        let results = files
            .iter()
            .map(validate_file)
            .collect::<Result<Vec<_>, _>>()?;
        // Reject unencodable individual assignments before any worker I/O.
        for file in files.iter().filter(|file| file.size != 0) {
            let request = LoadBlockRequest {
                block: talon_core::BlockId::new(
                    file.object.clone(),
                    0,
                    file.block_size,
                    file.version.clone(),
                ),
                len: file.size.min(u64::from(file.block_size)),
            };
            let bytes = request
                .encoded_len()
                .map_err(|e| LoadError::InvalidArgument(e.to_string()))?;
            if BATCH_LOAD_BODY_OVERHEAD + bytes > MAX_BATCH_LOAD_BYTES {
                return Err(LoadError::InvalidArgument(
                    "block identity exceeds batch frame limit".into(),
                ));
            }
        }
        if results.iter().all(|result| result.blocks == 0) {
            return Ok(results);
        }
        let mut remaining = results.iter().map(|r| r.blocks).collect::<Vec<_>>();
        let mut failures = vec![None; files.len()];
        let mut first_error = None;
        let mut topology = None;
        let credential_bound = talon_transport::current_credential_broker().is_some();
        let mut completion = tokio::time::timeout(Duration::from_secs(30 * 60), async {
            let snapshot = self.membership_snapshot().await?;
            topology = Some(snapshot.placement.clone());
            if snapshot.placement.worker_count() == 0 {
                return Err(LoadError::Placement(BlockReadError::NoOwners));
            }
            let mut plan = files.iter().enumerate().flat_map(|(index, file)| {
                iter_read(
                    file.object,
                    0,
                    file.size,
                    file.block_size,
                    file.version,
                    file.size,
                )
                .map(move |segment| (index, segment))
            });
            loop {
                let mut groups = HashMap::<_, Vec<(usize, LoadBlockRequest)>>::new();
                let mut planned_bytes = 0;
                for (index, segment) in plan.by_ref().take(MAX_BATCH_LOAD_BLOCKS * 8) {
                    let owner = snapshot
                        .placement
                        .primary(&segment.block)
                        .expect("non-empty placement");
                    let request = LoadBlockRequest {
                        block: segment.block,
                        len: u64::from(segment.len),
                    };
                    planned_bytes += request
                        .encoded_len()
                        .map_err(|e| LoadError::InvalidArgument(e.to_string()))?;
                    // One dynamic worker frame binds one backend and bucket.
                    // Static routes retain their existing per-worker batching.
                    let binding = credential_bound.then(|| {
                        (
                            request.block.object.backend,
                            request.block.object.bucket.clone(),
                        )
                    });
                    groups
                        .entry((owner.id.0.clone(), binding))
                        .or_default()
                        .push((index, request));
                    if planned_bytes >= MAX_BATCH_LOAD_BYTES * 8 {
                        break;
                    }
                }
                if groups.is_empty() {
                    break;
                }
                let mut batches = Vec::new();
                for requests in groups.into_values() {
                    let mut batch = Vec::new();
                    let mut bytes = BATCH_LOAD_BODY_OVERHEAD;
                    for (index, request) in requests {
                        let size = request
                            .encoded_len()
                            .map_err(|e| LoadError::InvalidArgument(e.to_string()))?;
                        if batch.len() == MAX_BATCH_LOAD_BLOCKS
                            || bytes + size > MAX_BATCH_LOAD_BYTES
                        {
                            batches.push(std::mem::take(&mut batch));
                            bytes = BATCH_LOAD_BODY_OVERHEAD;
                        }
                        bytes += size;
                        batch.push((index, request));
                    }
                    if !batch.is_empty() {
                        batches.push(batch);
                    }
                }
                let mut pending = stream::iter(batches)
                    .map(|batch| {
                        let topology = &snapshot.placement;
                        async move {
                            let (indices, blocks): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
                            let result = async {
                                let _permit = self
                                    .load_slots
                                    .acquire()
                                    .await
                                    .expect("load semaphore is never closed");
                                let blocks = &blocks;
                                self.with_load_owner(
                                    &blocks[0].block,
                                    topology,
                                    namespace,
                                    |client| async move {
                                        client
                                            .batch_load(blocks)
                                            .await
                                            .map(|failures| (client.addr().to_owned(), failures))
                                            .map_err(|source| LoadError::WorkerBatch {
                                                worker: client.addr().into(),
                                                source,
                                            })
                                    },
                                )
                                .await
                            }
                            .await;
                            (indices, result)
                        }
                    })
                    .buffer_unordered(8);
                while let Some((indices, result)) = pending.next().await {
                    for &index in &indices {
                        remaining[index] -= 1;
                    }
                    match result {
                        Ok((worker, block_failures)) => {
                            for failure in block_failures {
                                let index = indices[failure.index as usize];
                                first_error.get_or_insert_with(|| LoadError::WorkerBatch {
                                    worker: worker.clone(),
                                    source: WorkerLoadError::Rejected(failure.error.clone()),
                                });
                                record_failure(&mut failures, index, false, failure.error);
                            }
                        }
                        Err(error) => {
                            let diagnostic = error.to_string();
                            for index in indices {
                                record_failure(&mut failures, index, true, diagnostic.clone());
                            }
                            first_error.get_or_insert(error);
                        }
                    }
                }
            }
            Ok::<_, LoadError>(())
        })
        .await
        .unwrap_or(Err(LoadError::Timeout));
        // Also check topology replacement when the deadline interrupted dispatch.
        if topology.as_ref().is_some_and(|topology| {
            self.membership
                .last_good()
                .is_some_and(|current| !std::sync::Arc::ptr_eq(&current.placement, topology))
        }) {
            for (index, result) in results.iter().enumerate() {
                remaining[index] = result.blocks;
            }
            completion = Err(LoadError::MembershipChanged);
        }
        if let Err(error) = completion {
            for (index, _) in remaining
                .iter()
                .enumerate()
                .filter(|(_, count)| **count != 0)
            {
                record_failure(&mut failures, index, true, error.to_string());
            }
            first_error.get_or_insert(error);
        }
        if let Some(source) = first_error {
            return Err(LoadError::Batch {
                failed_files: failures.into_iter().flatten().collect(),
                source: Box::new(source),
            });
        }
        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CoordinatorClient, PlacementCache, WorkerClient};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use talon_core::{Backend, BlockId, NodeId, NodeInfo, NodeRole, ObjectId, Version};
    use talon_transport::{codec, ControlMessage, FrameHeader, HEADER_LEN};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn request_namespaces_share_clients_without_leaking_into_discovery() {
        use talon_core::NamespaceId;
        use talon_transport::{data, envelope, MsgType};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let node = NodeInfo {
            id: NodeId::new("worker"),
            address: address.clone(),
            role: NodeRole::Worker,
        };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let recorded = recorded.clone();
                let node = node.clone();
                tokio::spawn(async move {
                    // Close after each response to exercise stale pooled retries.
                    let mut bytes = [0; HEADER_LEN];
                    if socket.read_exact(&mut bytes).await.is_err() {
                        return;
                    }
                    let header = FrameHeader::decode(&bytes).unwrap();
                    let mut payload = vec![0; header.length as usize];
                    socket.read_exact(&mut payload).await.unwrap();
                    let (metadata, _) = envelope::decode(&header, &payload).unwrap();
                    let mut namespace = metadata.namespace.unwrap_or_default();
                    let mut frame = bytes.to_vec();
                    frame.extend_from_slice(&payload);
                    let (operation, response) = if header.msg_type == MsgType::Control {
                        let (schema, message, _) =
                            codec::decode_request_parts(&header, &payload).unwrap();
                        let (operation, reply) = match message {
                            ControlMessage::MembershipQuery {} => {
                                ("discovery", crate::membership_fixture::plain(vec![node]))
                            }
                            ControlMessage::StatObject { .. } => (
                                "stat",
                                ControlMessage::ObjectStat {
                                    size: 8,
                                    version: namespace.effective_name().into(),
                                },
                            ),
                            ControlMessage::ListObjects { .. } => (
                                "list",
                                ControlMessage::ObjectList {
                                    entries: vec![talon_transport::ObjectEntry {
                                        path: namespace.effective_name().into(),
                                        size: 8,
                                    }],
                                },
                            ),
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
                        assert_eq!(
                            schema,
                            if matches!(operation, "load" | "batch") {
                                6
                            } else {
                                7
                            }
                        );
                        (
                            operation,
                            codec::encode_for_schema(header.request_id, &reply, schema).unwrap(),
                        )
                    } else {
                        let request = if header.msg_type == MsgType::GetVersionedRangeNamespace {
                            let (_, scoped) =
                                data::decode_versioned_namespace_request(&frame).unwrap();
                            namespace = scoped.namespace;
                            scoped.request
                        } else {
                            data::decode_versioned_request(&frame).unwrap().1
                        };
                        let mut reply =
                            data::response_header_ok(header.request_id, request.request.len as u32)
                                .to_vec();
                        reply.extend_from_slice(&vec![
                            namespace.effective_name().as_bytes()[0];
                            request.request.len as usize
                        ]);
                        ("read", reply)
                    };
                    if namespace.is_default() {
                        assert!(header.version < 3);
                        assert_ne!(header.msg_type, MsgType::GetVersionedRangeNamespace);
                    }
                    recorded
                        .lock()
                        .unwrap()
                        .push((operation, namespace.effective_name().to_owned()));
                    socket.write_all(&response).await.unwrap();
                });
            }
        });
        let coordinator = CoordinatorClient::new(address.clone());
        let reader = reader(address, &[]);
        let object = object();
        let version = Version::new("v1");
        let file = FileView {
            object: &object,
            version: &version,
            size: 8,
            block_size: 8,
        };
        let block = BlockId::new(object.clone(), 0, 8, version.clone());
        for name in ["alpha", "beta", "default"] {
            let namespace = NamespaceId::named(name);
            assert_eq!(
                coordinator
                    .stat_object(&object, &namespace)
                    .await
                    .unwrap()
                    .version,
                name
            );
            assert_eq!(
                coordinator
                    .list_objects("s3/bucket", &namespace)
                    .await
                    .unwrap()[0]
                    .path,
                name
            );
            let mut bytes = [0; 8];
            reader
                .read_versioned_block_into(&block, 0, &mut bytes, 8, &namespace)
                .await
                .unwrap();
            assert_eq!(bytes, [name.as_bytes()[0]; 8]);
            reader.load(&file, 0, &namespace).await.unwrap();
            reader
                .batch_load(std::slice::from_ref(&file), 0, &namespace)
                .await
                .unwrap();
        }
        drop(reader);
        let recorded = requests.lock().unwrap();
        for operation in ["stat", "list", "read", "load", "batch"] {
            let names = recorded
                .iter()
                .filter(|(kind, _)| *kind == operation)
                .map(|(_, name)| name.as_str())
                .collect::<Vec<_>>();
            assert_eq!(names, ["alpha", "beta", "default"], "{operation}");
        }
        assert!(recorded.iter().any(|(kind, _)| *kind == "discovery"));
        assert!(recorded
            .iter()
            .filter(|(kind, _)| *kind == "discovery")
            .all(|(_, name)| name == "default"));
        server.abort();
    }

    async fn receive(stream: &mut TcpStream) -> Option<(u32, ControlMessage)> {
        let mut header = [0; HEADER_LEN];
        stream.read_exact(&mut header).await.ok()?;
        let parsed = FrameHeader::decode(&header).unwrap();
        let mut frame = header.to_vec();
        frame.resize(HEADER_LEN + parsed.length as usize, 0);
        stream.read_exact(&mut frame[HEADER_LEN..]).await.unwrap();
        Some((parsed.request_id, codec::decode_request(&frame).unwrap().1))
    }

    struct Worker {
        node: NodeInfo,
        requests: Arc<Mutex<Vec<(BlockId, u64)>>>,
        batch_sizes: Arc<Mutex<Vec<usize>>>,
        peak: Arc<AtomicUsize>,
        task: tokio::task::JoinHandle<()>,
    }
    impl Drop for Worker {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn worker(id: &str, delay: Duration, ok: bool) -> Worker {
        worker_with_failure_mode(id, delay, ok, false).await
    }

    async fn worker_with_failure_mode(
        id: &str,
        delay: Duration,
        ok: bool,
        detailed: bool,
    ) -> Worker {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = NodeInfo {
            id: NodeId::new(id),
            address: listener.local_addr().unwrap().to_string(),
            role: NodeRole::Worker,
        };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let batch_sizes = Arc::new(Mutex::new(Vec::new()));
        let recorded_batches = batch_sizes.clone();
        let peak = Arc::new(AtomicUsize::new(0));
        let recorded = requests.clone();
        let peak_load = peak.clone();
        let active = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (mut stream, _) = accepted.unwrap();
                        let (requests, peak, active) = (recorded.clone(), peak_load.clone(), active.clone());
                        let batches = recorded_batches.clone();
                        connections.spawn(async move {
                            while let Some((id, request)) = receive(&mut stream).await {
                                let batch_count = match &request {
                                    ControlMessage::BatchLoad { blocks } => Some(blocks.len()),
                                    _ => None,
                                };
                                match request {
                                    ControlMessage::LoadBlock { block, len } => requests.lock().unwrap().push((block, len)),
                                    ControlMessage::BatchLoad { blocks } => {
                                        batches.lock().unwrap().push(blocks.len());
                                        requests.lock().unwrap().extend(blocks.into_iter().map(|r| (r.block, r.len)));
                                    }
                                    other => panic!("unexpected request: {other:?}"),
                                }
                                peak.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                                tokio::time::sleep(delay).await;
                                active.fetch_sub(1, Ordering::SeqCst);
                                let response = if let (true, Some(count)) = (detailed, batch_count) {
                                    ControlMessage::BatchLoadResult { failures: (0..count).filter(|_| !ok)
                                        .map(|index| talon_transport::LoadBlockFailure::new(index as u32, "origin failure".into())).collect() }
                                } else {
                                    ControlMessage::Ack { ok, detail: (!ok).then(|| "origin unavailable".into()) }
                                };
                                if stream.write_all(&codec::encode(id, &response).unwrap()).await.is_err() { break; }
                            }
                        });
                    }
                    Some(result) = connections.join_next(), if !connections.is_empty() => { result.unwrap(); }
                }
            }
        });
        Worker {
            node,
            requests,
            batch_sizes,
            peak,
            task,
        }
    }

    fn reader(address: String, nodes: &[NodeInfo]) -> BlockReader {
        let reader = BlockReader::new(
            CoordinatorClient::new(address),
            Arc::new(PlacementCache::new(30_000)),
            1,
        );
        if !nodes.is_empty() {
            install_membership(&reader, nodes, std::time::Instant::now());
        }
        reader
    }
    fn install_membership(reader: &BlockReader, nodes: &[NodeInfo], observed: std::time::Instant) {
        let ControlMessage::MembershipList { mut view } =
            crate::membership_fixture::plain(nodes.to_vec())
        else {
            unreachable!()
        };
        let registry = talon_core::worker_membership::MemberRegistry {
            format_version: 1,
            members: view.workers.iter().map(|w| w.member.clone()).collect(),
        };
        view.topology_token = registry.topology_token();
        reader
            .membership
            .replace(view, observed, &crate::ConnectionPool::new());
    }

    fn object() -> ObjectId {
        ObjectId::new(Backend::S3, "bucket", "file")
    }

    #[tokio::test]
    async fn credential_batches_keep_origin_bindings_separate_on_the_same_worker() {
        let target = worker("a", Duration::ZERO, true).await;
        let reader = reader("127.0.0.1:0".into(), std::slice::from_ref(&target.node));
        let objects = [
            ObjectId::new(Backend::S3, "a", "first"),
            ObjectId::new(Backend::S3, "b", "second"),
            ObjectId::new(Backend::S3, "a", "third"),
            ObjectId::new(Backend::Gcs, "a", "fourth"),
        ];
        let version = Version::new("v1");
        let files: Vec<_> = objects
            .iter()
            .map(|object| FileView {
                object,
                version: &version,
                size: 8,
                block_size: 8,
            })
            .collect();
        talon_transport::RequestContext::from_properties(&[(
            "credential_broker",
            r#"{"url":"http://broker","request":{"csp":"aws","region":"us-east-1","roleArn":"role"},"origin":{"endpoint":"storage.example","region":"us-west-2"}}"#,
        )])
        .unwrap()
        .scope(reader.batch_load(&files, 0, &talon_core::NamespaceId::Unattributed))
        .await
        .unwrap();
        {
            let sizes = target.batch_sizes.lock().unwrap();
            let requests = target.requests.lock().unwrap();
            assert_eq!(sizes.len(), 3);
            let mut offset = 0;
            for &size in sizes.iter() {
                let first = &requests[offset].0.object;
                assert!(requests[offset..offset + size].iter().all(|(block, _)| {
                    block.object.backend == first.backend && block.object.bucket == first.bucket
                }));
                offset += size;
            }
        }
        target.batch_sizes.lock().unwrap().clear();
        target.requests.lock().unwrap().clear();
        reader
            .batch_load(&files, 0, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap();
        assert_eq!(
            *target.batch_sizes.lock().unwrap(),
            [4],
            "static grouping stays unchanged"
        );
    }

    #[tokio::test]
    async fn load_does_not_route_to_offline_or_conflicting_instances() {
        use talon_core::worker_membership::InstanceState;
        let a = worker("a", Duration::ZERO, true).await;
        let reader = reader("127.0.0.1:0".into(), std::slice::from_ref(&a.node));
        let file = FileView {
            object: &object(),
            version: &Version::new("v1"),
            size: 8,
            block_size: 8,
        };
        for state in [InstanceState::Offline, InstanceState::Conflict] {
            let ControlMessage::MembershipList { mut view } =
                crate::membership_fixture::plain(vec![a.node.clone()])
            else {
                unreachable!()
            };
            view.workers[0].state = state;
            reader.membership.replace(
                view,
                std::time::Instant::now(),
                &crate::ConnectionPool::new(),
            );
            for error in [
                reader
                    .load(&file, 100, &talon_core::NamespaceId::Unattributed)
                    .await
                    .unwrap_err(),
                reader
                    .batch_load(
                        std::slice::from_ref(&file),
                        100,
                        &talon_core::NamespaceId::Unattributed,
                    )
                    .await
                    .unwrap_err(),
            ] {
                let error = match error {
                    LoadError::Batch {
                        failed_files,
                        source,
                    } => {
                        assert_eq!(failed_files.len(), 1);
                        assert_eq!(failed_files[0].index, 0);
                        assert!(failed_files[0].uncertain);
                        *source
                    }
                    other => other,
                };
                assert!(
                    matches!(error, LoadError::Placement(BlockReadError::Worker(crate::WorkerError::Remote(ref error))) if error.code == talon_transport::DataErrorCode::Unavailable)
                );
            }
        }
        assert!(a.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn batch_partial_failures_span_frames_and_deduplicate_input_indices() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = NodeInfo {
            id: NodeId::new("partial"),
            address: listener.local_addr().unwrap().to_string(),
            role: NodeRole::Worker,
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let calls = observed.clone();
                tokio::spawn(async move {
                    while let Some((id, ControlMessage::BatchLoad { blocks })) =
                        receive(&mut stream).await
                    {
                        calls.fetch_add(blocks.len(), Ordering::SeqCst);
                        let failures = blocks
                            .iter()
                            .enumerate()
                            .filter(|(_, b)| b.block.object.object_path == "bad")
                            .map(|(index, _)| {
                                talon_transport::LoadBlockFailure::new(
                                    index as u32,
                                    "origin failure".into(),
                                )
                            })
                            .collect();
                        let response = ControlMessage::BatchLoadResult { failures };
                        stream
                            .write_all(&codec::encode(id, &response).unwrap())
                            .await
                            .unwrap();
                    }
                });
            }
        });
        let reader = reader("127.0.0.1:0".into(), &[node]);
        let good = object();
        let bad = ObjectId::new(Backend::S3, "bucket", "bad");
        let version = Version::new("v1");
        let files = [
            FileView {
                object: &good,
                version: &version,
                size: 8,
                block_size: 8,
            },
            FileView {
                object: &bad,
                version: &version,
                size: 1025 * 8,
                block_size: 8,
            },
            FileView {
                object: &good,
                version: &version,
                size: 0,
                block_size: 8,
            },
            FileView {
                object: &bad,
                version: &version,
                size: 8,
                block_size: 8,
            },
            FileView {
                object: &good,
                version: &version,
                size: 8,
                block_size: 8,
            },
        ];
        let error = reader
            .batch_load(&files, 0, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap_err();
        assert_eq!(
            error
                .failed_files()
                .iter()
                .map(|f| (f.index, f.uncertain))
                .collect::<Vec<_>>(),
            [(1, false), (3, false)]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1028);
        server.abort();
    }

    #[tokio::test]
    async fn batch_aggregates_file_failures_across_workers_without_losing_successes() {
        let a = worker_with_failure_mode("a", Duration::ZERO, true, true).await;
        let b = worker_with_failure_mode("b", Duration::ZERO, false, true).await;
        let reader = reader("127.0.0.1:0".into(), &[a.node.clone(), b.node.clone()]);
        let version = Version::new("v1");
        let snapshot = reader.membership.last_good().unwrap();
        let good = (0..1000)
            .map(|i| ObjectId::new(Backend::S3, "bucket", format!("good-{i}")))
            .find(|object| {
                snapshot
                    .placement
                    .primary(&BlockId::new(object.clone(), 0, 8, version.clone()))
                    .unwrap()
                    .id
                    == a.node.id
            })
            .unwrap();
        let mixed = object();
        let files = [
            FileView {
                object: &good,
                version: &version,
                size: 8,
                block_size: 8,
            },
            FileView {
                object: &mixed,
                version: &version,
                size: 64 * 8,
                block_size: 8,
            },
            FileView {
                object: &mixed,
                version: &version,
                size: 0,
                block_size: 8,
            },
            FileView {
                object: &mixed,
                version: &version,
                size: 64 * 8,
                block_size: 8,
            },
        ];
        let error = reader
            .batch_load(&files, 0, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap_err();
        assert_eq!(
            error
                .failed_files()
                .iter()
                .map(|f| (f.index, f.uncertain))
                .collect::<Vec<_>>(),
            [(1, false), (3, false)]
        );
        let successful = a.requests.lock().unwrap().len();
        let failed = b.requests.lock().unwrap().len();
        assert!(successful > 1 && failed > 1);
        assert_eq!(successful + failed, 129);
    }

    #[tokio::test]
    async fn malformed_batch_failure_index_is_unconfirmed_not_success() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = NodeInfo {
            id: NodeId::new("invalid"),
            address: listener.local_addr().unwrap().to_string(),
            role: NodeRole::Worker,
        };
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (id, _) = receive(&mut stream).await.unwrap();
            let reply = ControlMessage::BatchLoadResult {
                failures: vec![talon_transport::LoadBlockFailure::new(
                    1,
                    "outside request".into(),
                )],
            };
            stream
                .write_all(&codec::encode(id, &reply).unwrap())
                .await
                .unwrap();
        });
        let reader = reader("127.0.0.1:0".into(), &[node]);
        let object = object();
        let version = Version::new("v1");
        let file = FileView {
            object: &object,
            version: &version,
            size: 8,
            block_size: 8,
        };
        let error = reader
            .batch_load(&[file], 0, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap_err();
        assert_eq!(
            error
                .failed_files()
                .iter()
                .map(|f| (f.index, f.uncertain))
                .collect::<Vec<_>>(),
            [(0, true)]
        );
        assert!(error.failed_files()[0].error.contains("index exceeds"));
        server.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn batch_timeout_reports_unconfirmed_files_but_excludes_empty_files() {
        let a = worker("slow", Duration::from_secs(3600), true).await;
        let reader = reader("127.0.0.1:0".into(), std::slice::from_ref(&a.node));
        let object = object();
        let version = Version::new("v1");
        let files = [
            FileView {
                object: &object,
                version: &version,
                size: 8,
                block_size: 8,
            },
            FileView {
                object: &object,
                version: &version,
                size: 0,
                block_size: 8,
            },
        ];
        let error = reader
            .batch_load(&files, 0, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap_err();
        assert_eq!(
            error
                .failed_files()
                .iter()
                .map(|f| (f.index, f.uncertain))
                .collect::<Vec<_>>(),
            [(0, true)]
        );
    }

    #[tokio::test]
    async fn batch_load_sends_1024_assignments_per_frame_and_preserves_input_results() {
        let a = worker("a", Duration::ZERO, true).await;
        let reader = reader("127.0.0.1:0".into(), std::slice::from_ref(&a.node));
        let objects = (0..1025)
            .map(|i| ObjectId::new(Backend::S3, "bucket", format!("file-{i}")))
            .collect::<Vec<_>>();
        let version = Version::new("v1");
        let mut files = objects
            .iter()
            .enumerate()
            .map(|(i, object)| FileView {
                object,
                version: &version,
                size: (i % 8 + 1) as u64,
                block_size: 8,
            })
            .collect::<Vec<_>>();
        files.push(FileView {
            object: &objects[0],
            version: &version,
            size: 0,
            block_size: 8,
        });
        let results = reader
            .batch_load(&files, 100, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap();
        assert_eq!(results.len(), files.len());
        for (result, file) in results.iter().zip(&files) {
            assert_eq!(result.size, file.size);
            assert_eq!(result.blocks, u64::from(file.size != 0));
        }
        let mut sizes = a.batch_sizes.lock().unwrap().clone();
        sizes.sort_unstable();
        assert_eq!(
            sizes,
            [1, 1024],
            "1025 files must use two batch frames, not 1025 single LOADs"
        );
        assert_eq!(a.requests.lock().unwrap().len(), 1025);
    }

    #[tokio::test]
    async fn batch_load_groups_multiple_files_by_maglev_owner() {
        let a = worker("a", Duration::ZERO, true).await;
        let b = worker("b", Duration::ZERO, true).await;
        let reader = reader("127.0.0.1:0".into(), &[a.node.clone(), b.node.clone()]);
        let object_a = object();
        let object_b = ObjectId::new(Backend::S3, "bucket", "other");
        let version = Version::new("v2");
        let files = [
            FileView {
                object: &object_a,
                version: &version,
                size: 131,
                block_size: 8,
            },
            FileView {
                object: &object_b,
                version: &version,
                size: 25,
                block_size: 8,
            },
        ];
        assert_eq!(
            reader
                .batch_load(&files, 100, &talon_core::NamespaceId::Unattributed)
                .await
                .unwrap(),
            [
                LoadResult {
                    size: 131,
                    blocks: 17
                },
                LoadResult {
                    size: 25,
                    blocks: 4
                }
            ]
        );
        let snapshot = reader.membership.last_good().unwrap();
        let mut total = 0;
        for worker in [&a, &b] {
            let requests = worker.requests.lock().unwrap();
            assert!(!requests.is_empty());
            assert_eq!(
                worker.batch_sizes.lock().unwrap().as_slice(),
                &[requests.len()]
            );
            for (block, len) in requests.iter() {
                assert_eq!(
                    snapshot.placement.primary(block).unwrap().id,
                    worker.node.id
                );
                assert_eq!(block.version, version);
                let size = if block.object == object_a { 131 } else { 25 };
                assert_eq!(*len, 8.min(size - block.offset));
            }
            total += requests.len();
        }
        assert_eq!(total, 21);
    }

    #[tokio::test]
    async fn batch_load_splits_long_identities_by_bytes_and_rejects_invalid_input_before_io() {
        let a = worker("a", Duration::ZERO, true).await;
        let reader = reader("127.0.0.1:0".into(), std::slice::from_ref(&a.node));
        let object = ObjectId::new(Backend::S3, "bucket", "x".repeat(600_000));
        let version = Version::new("v1");
        let files = [FileView {
            object: &object,
            version: &version,
            size: 16,
            block_size: 8,
        }];
        reader
            .batch_load(&files, 100, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap();
        assert_eq!(a.batch_sizes.lock().unwrap().as_slice(), &[1, 1]);
        let invalid = FileView {
            block_size: 0,
            ..files[0]
        };
        assert!(matches!(
            reader
                .batch_load(
                    &[files[0].clone(), invalid],
                    100,
                    &talon_core::NamespaceId::Unattributed
                )
                .await,
            Err(LoadError::InvalidArgument(_))
        ));
        assert!(reader
            .batch_load(&[], 100, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(a.requests.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn batch_and_single_load_share_capacity_and_batch_failure_is_not_retried() {
        let a = worker("a", Duration::from_millis(10), true).await;
        let reader = reader("127.0.0.1:0".into(), std::slice::from_ref(&a.node));
        let file = FileView {
            object: &object(),
            version: &Version::new("v1"),
            size: 8192 * 8,
            block_size: 8,
        };
        let files = [file.clone()];
        let single_file = FileView { size: 128, ..file };
        let (batch, single) = tokio::join!(
            reader.batch_load(&files, 100, &talon_core::NamespaceId::Unattributed),
            reader.load(&single_file, 100, &talon_core::NamespaceId::Unattributed)
        );
        batch.unwrap();
        single.unwrap();
        assert_eq!(a.peak.load(Ordering::SeqCst), 8);
        assert_eq!(a.batch_sizes.lock().unwrap().len(), 8);
        let rejected = worker("rejected", Duration::ZERO, false).await;
        let reader = self::reader("127.0.0.1:0".into(), std::slice::from_ref(&rejected.node));
        assert!(matches!(
            reader
                .batch_load(&[FileView { size: 8, ..file }], 100, &talon_core::NamespaceId::Unattributed)
                .await,
            Err(LoadError::Batch { failed_files, .. }) if failed_files.len() == 1 && failed_files[0].uncertain
        ));
        assert_eq!(rejected.batch_sizes.lock().unwrap().len(), 1);
        assert_eq!(reader.load_slots.available_permits(), 8);
    }

    #[tokio::test]
    async fn load_routes_blocks_while_background_discovery_is_stalled() {
        let discovery = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = worker("a", Duration::ZERO, true).await;
        let b = worker("b", Duration::ZERO, true).await;
        let c = worker("c", Duration::ZERO, true).await;
        let reader = reader(
            discovery.local_addr().unwrap().to_string(),
            &[a.node.clone(), b.node.clone(), c.node.clone()],
        );
        // Hold the independently started discovery RPC without responding.
        let (_discovery_socket, _) = discovery.accept().await.unwrap();
        let result = reader
            .load(
                &FileView {
                    object: &object(),
                    version: &Version::new("v1"),
                    size: 131,
                    block_size: 8,
                },
                100,
                &talon_core::NamespaceId::Unattributed,
            )
            .await
            .unwrap();
        assert_eq!(
            result,
            LoadResult {
                size: 131,
                blocks: 17
            }
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), discovery.accept())
                .await
                .is_err(),
            "LOAD must not start another discovery request"
        );
        let placement = reader.membership.last_good().unwrap().placement;
        let mut offsets = Vec::new();
        for worker in [&a, &b, &c] {
            let requests = worker.requests.lock().unwrap();
            assert!(!requests.is_empty());
            for (block, len) in requests.iter() {
                assert_eq!(placement.primary(block).unwrap().id, worker.node.id);
                assert_eq!(block.version, Version::new("v1"));
                assert_eq!(*len, if block.offset == 128 { 3 } else { 8 });
                offsets.push(block.offset);
            }
        }
        offsets.sort_unstable();
        assert_eq!(offsets, (0..17).map(|n| n * 8).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn loads_recover_when_periodic_discovery_adds_a_local_worker() {
        use talon_core::NamespaceId;
        use talon_transport::ZonedNodeInfo;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let reader = reader(listener.local_addr().unwrap().to_string(), &[]);
        let remote = worker("remote", Duration::ZERO, true).await;
        let local = worker("local", Duration::ZERO, true).await;
        let member = |worker: &Worker| ZonedNodeInfo {
            info: worker.node.clone(),
            zone: Some(worker.node.id.0.clone()),
        };
        let deadline = Duration::from_secs(3);
        let (mut socket, _) = tokio::time::timeout(deadline, listener.accept())
            .await
            .unwrap()
            .unwrap();
        let file = FileView {
            object: &object(),
            version: &Version::new("v1"),
            size: 8,
            block_size: 8,
        };
        let files = std::slice::from_ref(&file);
        let namespace = NamespaceId::Unattributed;
        for (workers, available) in [
            (vec![member(&remote)], false),
            (vec![member(&local), member(&remote)], true),
        ] {
            let (id, query) = tokio::time::timeout(deadline, receive(&mut socket))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(query, ControlMessage::MembershipQuery {});
            let topology_token = workers.len() as u64;
            let ControlMessage::MembershipList { mut view } =
                crate::membership_fixture::zoned(workers)
            else {
                unreachable!()
            };
            view.topology_token = topology_token;
            view.zone_affinity = true;
            view.client_zone = Some("local".into());
            view.valid_for_ms = 100;
            socket
                .write_all(&codec::encode(id, &ControlMessage::MembershipList { view }).unwrap())
                .await
                .unwrap();
            tokio::time::timeout(deadline, async {
                reader.membership_snapshot().await.unwrap();
                while reader.has_serving_workers() != available {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();

            let load = reader.load(&file, 0, &namespace).await;
            let batch = reader.batch_load(files, 0, &namespace).await;
            if available {
                assert_eq!(load.unwrap().blocks, 1);
                assert_eq!(batch.unwrap()[0].blocks, 1);
            } else {
                assert!(matches!(
                    load,
                    Err(LoadError::Placement(BlockReadError::NoOwners))
                ));
                assert!(matches!(batch, Err(LoadError::Batch { source, .. })
                    if matches!(*source, LoadError::Placement(BlockReadError::NoOwners))));
            }
        }
        assert!(remote.requests.lock().unwrap().is_empty());
        assert_eq!(local.requests.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn discovered_membership_keeps_load_working_after_coordinator_stops() {
        let a = worker("a", Duration::ZERO, true).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let reader = reader(listener.local_addr().unwrap().to_string(), &[]);
        let node = a.node.clone();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (id, request) = receive(&mut socket).await.unwrap();
            assert_eq!(request, ControlMessage::MembershipQuery {});
            let reply = crate::membership_fixture::plain(vec![node]);
            socket
                .write_all(&codec::encode(id, &reply).unwrap())
                .await
                .unwrap();
            // Dropping listener and socket ends discovery before any LOAD reply.
        });
        let file = FileView {
            object: &object(),
            version: &Version::new("v1"),
            size: 17,
            block_size: 8,
        };
        reader
            .load(&file, 100, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap();
        server.await.unwrap();
        reader
            .load(&file, 101, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap();
        reader
            .batch_load(
                std::slice::from_ref(&file),
                102,
                &talon_core::NamespaceId::Unattributed,
            )
            .await
            .unwrap();
        assert_eq!(a.requests.lock().unwrap().len(), 9);
        assert_eq!(a.batch_sizes.lock().unwrap().as_slice(), &[3]);
        install_membership(
            &reader,
            std::slice::from_ref(&a.node),
            std::time::Instant::now() - Duration::from_secs(1),
        );
        reader
            .load(&file, 103, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap();
        reader
            .batch_load(&[file], 104, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap();
        assert_eq!(a.requests.lock().unwrap().len(), 15);
    }

    #[tokio::test]
    async fn load_clones_share_a_bounded_window_and_release_it_after_timeout() {
        let a = worker("a", Duration::from_millis(10), true).await;
        let reader = reader("127.0.0.1:0".into(), std::slice::from_ref(&a.node));
        let clone = reader.clone();
        let file = FileView {
            object: &object(),
            version: &Version::new("v1"),
            size: 800,
            block_size: 8,
        };
        let (left, right) = tokio::join!(
            reader.load(&file, 100, &talon_core::NamespaceId::Unattributed),
            clone.load(&file, 100, &talon_core::NamespaceId::Unattributed)
        );
        assert_eq!(left.unwrap().blocks, 100);
        assert_eq!(right.unwrap().blocks, 100);
        assert_eq!(a.peak.load(Ordering::SeqCst), 8);
        let stalled = worker("stalled", Duration::from_secs(240), true).await;
        let reader = self::reader("127.0.0.1:0".into(), std::slice::from_ref(&stalled.node));
        let clone = reader.clone();
        let pending = tokio::spawn(async move {
            clone
                .load(
                    &FileView {
                        object: &object(),
                        version: &Version::new("v1"),
                        size: 8,
                        block_size: 8,
                    },
                    100,
                    &talon_core::NamespaceId::Unattributed,
                )
                .await
        });
        wait_for_requests(&stalled, 1).await;
        // Pause only after real TCP I/O completes: auto-advancing time while
        // sockets connect can jump straight to the overall LOAD deadline.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(121)).await;
        let result = pending.await.unwrap();
        assert!(
            matches!(result, Err(LoadError::Worker { source: WorkerLoadError::Io(error), .. }) if error.kind() == std::io::ErrorKind::TimedOut)
        );
        assert_eq!(reader.load_slots.available_permits(), 8);
    }

    async fn wait_for_requests(worker: &Worker, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while worker.requests.lock().unwrap().len() < count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn cancelling_load_stops_dispatch_and_releases_client_capacity() {
        let a = worker("a", Duration::from_secs(240), true).await;
        let reader = reader("127.0.0.1:0".into(), std::slice::from_ref(&a.node));
        let clone = reader.clone();
        let pending = tokio::spawn(async move {
            clone
                .load(
                    &FileView {
                        object: &object(),
                        version: &Version::new("v1"),
                        size: 800,
                        block_size: 8,
                    },
                    100,
                    &talon_core::NamespaceId::Unattributed,
                )
                .await
        });
        wait_for_requests(&a, 8).await;
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        assert_eq!(reader.load_slots.available_permits(), 8);
        assert_eq!(a.requests.lock().unwrap().len(), 8);
    }

    #[tokio::test]
    async fn in_flight_loads_only_fail_when_zone_membership_changes() {
        use talon_core::worker_membership::{InstanceState, MemberRegistry, WorkerDiscovery};

        let file = FileView {
            object: &object(),
            version: &Version::new("v1"),
            size: 8,
            block_size: 8,
        };
        let namespace = talon_core::NamespaceId::Unattributed;
        for (before, after, zone) in [(0, 8, "b"), (8, 9, "b"), (0, 1, "a")] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let reader = reader("127.0.0.1:0".into(), &[]);
            let pool = crate::ConnectionPool::new();
            let install = |count| {
                let mut registry = MemberRegistry::default();
                registry.register("local", Some("a")).unwrap();
                for i in 0..count {
                    registry
                        .register(&format!("worker-{i}"), Some(zone))
                        .unwrap();
                }
                let mut view = WorkerDiscovery::retained(&registry, &[]);
                view.zone_affinity = true;
                view.client_zone = Some("a".into());
                view.workers[0].state = InstanceState::Serving {
                    instance_id: "local-instance".into(),
                    address: listener.local_addr().unwrap().to_string(),
                };
                reader
                    .membership
                    .replace(view, std::time::Instant::now(), &pool)
            };
            let initial = install(before);
            let respond = async {
                // Hold both acknowledgements until the new view has been published.
                let mut replies = Vec::new();
                for _ in 0..2 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let (id, request) = receive(&mut stream).await.unwrap();
                    let reply = match request {
                        ControlMessage::LoadBlock { .. } => ControlMessage::Ack {
                            ok: true,
                            detail: None,
                        },
                        ControlMessage::BatchLoad { .. } => {
                            ControlMessage::BatchLoadResult { failures: vec![] }
                        }
                        other => panic!("unexpected request: {other:?}"),
                    };
                    replies.push((stream, codec::encode(id, &reply).unwrap()));
                }
                assert_ne!(initial.epoch, install(after).epoch);
                for (mut stream, reply) in replies {
                    stream.write_all(&reply).await.unwrap();
                }
            };
            let (single, batch, ()) = tokio::join!(
                reader.load(&file, 100, &namespace),
                reader.batch_load(std::slice::from_ref(&file), 100, &namespace),
                async {
                    tokio::time::timeout(Duration::from_secs(5), respond)
                        .await
                        .unwrap()
                }
            );
            if zone == "a" {
                assert!(matches!(single, Err(LoadError::MembershipChanged)));
                assert!(matches!(batch, Err(LoadError::Batch { source, .. })
                    if matches!(*source, LoadError::MembershipChanged)));
            } else {
                let expected = LoadResult { size: 8, blocks: 1 };
                assert_eq!(single.unwrap(), expected);
                assert_eq!(batch.unwrap(), [expected]);
            }
        }
    }

    #[tokio::test]
    async fn load_retries_a_closed_pooled_connection_once() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = WorkerClient::new(listener.local_addr().unwrap().to_string());
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (id, message) = receive(&mut stream).await.unwrap();
                assert!(matches!(message, ControlMessage::LoadBlock { .. }));
                stream
                    .write_all(
                        &codec::encode(
                            id,
                            &ControlMessage::Ack {
                                ok: true,
                                detail: None,
                            },
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                // Retire the connection after its acknowledgement.
            }
        });
        let block = BlockId::new(object(), 0, 8, Version::new("v1"));
        client.load_block(&block, 8).await.unwrap();
        client.load_block(&block, 8).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn load_surfaces_worker_failure_and_rejects_invalid_coordinates_without_io() {
        let a = worker("a", Duration::ZERO, false).await;
        let reader = reader("127.0.0.1:0".into(), std::slice::from_ref(&a.node));
        let file = FileView {
            object: &object(),
            version: &Version::new("v1"),
            size: 8,
            block_size: 8,
        };
        assert!(matches!(
            reader
                .load(
                    &FileView {
                        size: u64::MAX,
                        ..file
                    },
                    100,
                    &talon_core::NamespaceId::Unattributed
                )
                .await,
            Err(LoadError::InvalidArgument(_))
        ));
        assert!(matches!(
            reader
                .load(
                    &FileView {
                        block_size: 0,
                        ..file
                    },
                    100,
                    &talon_core::NamespaceId::Unattributed
                )
                .await,
            Err(LoadError::InvalidArgument(_))
        ));
        assert_eq!(
            reader
                .load(
                    &FileView { size: 0, ..file },
                    100,
                    &talon_core::NamespaceId::Unattributed
                )
                .await
                .unwrap()
                .blocks,
            0
        );
        assert!(a.requests.lock().unwrap().is_empty());
        let error = reader
            .load(&file, 100, &talon_core::NamespaceId::Unattributed)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            LoadError::Worker {
                offset: 0,
                source: WorkerLoadError::Rejected(_),
                ..
            }
        ));
        assert_eq!(
            a.requests.lock().unwrap().len(),
            1,
            "rejections must not be retried"
        );
    }

    #[tokio::test]
    async fn load_rejects_oversized_and_uncorrelated_worker_replies() {
        for oversized in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (id, _) = receive(&mut stream).await.unwrap();
                let header = FrameHeader::new(
                    talon_transport::MsgType::Control,
                    if oversized { id } else { id.wrapping_add(1) },
                    if oversized {
                        talon_transport::MAX_CONTROL_PAYLOAD_LEN + 1
                    } else {
                        0
                    },
                );
                stream.write_all(&header.encode()).await.unwrap();
            });
            let block = BlockId::new(object(), 0, 8, Version::new("v1"));
            assert!(matches!(
                WorkerClient::new(address).load_block(&block, 8).await,
                Err(WorkerLoadError::Protocol(_))
            ));
            server.await.unwrap();
        }
    }
}
