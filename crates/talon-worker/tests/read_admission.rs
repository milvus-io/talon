use std::{net::SocketAddr, sync::Arc, time::Duration};

use bytes::Bytes;
use talon_core::{
    Backend, BackendStore, NamespaceId, NodeId, NodeInfo, NodeRole, ObjectId, ObjectStat, Result,
    Version, WorkerConfig, WorkerConfigPatch,
};
use talon_transport::{data, DataErrorCode, Flags, FrameHeader, DEFAULT_READ_TIMEOUT};
use talon_worker::{
    page_access_store::CacheRootLock, BlockIndex, InFlightLoads, Worker, WorkerObservability,
};
use tokio::{io::AsyncWriteExt, net::TcpStream};

struct Origin;

#[async_trait::async_trait]
impl BackendStore for Origin {
    async fn fetch_range(&self, _: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
        Ok(Bytes::from_static(b"abcdefgh").slice(offset as usize..(offset + len) as usize))
    }

    async fn fetch_range_if_match(
        &self,
        object: &ObjectId,
        offset: u64,
        len: u64,
        version: Option<&Version>,
    ) -> Result<Bytes> {
        assert_eq!(version, Some(&Version::new("v1")));
        self.fetch_range(object, offset, len).await
    }

    async fn head(&self, _: &ObjectId) -> Result<ObjectStat> {
        Ok(ObjectStat {
            len: 8,
            version: Version::new("v1"),
        })
    }
}

fn worker(root: &tempfile::TempDir, uring: bool) -> (Arc<Worker>, Arc<WorkerObservability>) {
    let patch = WorkerConfigPatch::from_toml(
        r#"
backend = "s3"
block_size = 8
small_object_threshold_bytes = 0
l2_page_size_bytes = 0
page_tti_hours = 0

[[namespace_rules]]
pattern = "limited-*"
config = { rate_limits = { read_throughput = { rate = 1 } } }
"#,
    )
    .unwrap();
    let config = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
    let obs = Arc::new(
        WorkerObservability::new(
            "test".into(),
            NodeInfo {
                id: NodeId::new("worker"),
                address: "127.0.0.1:1".into(),
                role: NodeRole::Worker,
            },
            "127.0.0.1:2".into(),
            config.capacity_bytes,
            Arc::new(BlockIndex::new()),
            Arc::new(InFlightLoads::new()),
        )
        .unwrap(),
    );
    obs.readiness().set_backend_ready(true);
    obs.readiness().set_store_ready(true);
    obs.readiness().set_control_registered(true);
    let worker = Worker::open_namespaces_with_uring(
        &config,
        Arc::new(CacheRootLock::acquire(root.path()).unwrap()),
        Arc::new(Origin),
        obs.metrics().clone(),
        uring,
    )
    .unwrap();
    (Arc::new(worker), obs)
}

async fn exchange(stream: &mut TcpStream, frame: Vec<u8>) -> (FrameHeader, Vec<u8>) {
    stream.write_all(&frame).await.unwrap();
    talon_transport::read_frame(stream, DEFAULT_READ_TIMEOUT)
        .await
        .unwrap()
}

async fn check_admission(address: SocketAddr) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let object = ObjectId::new(Backend::S3, "bucket", "object");
    let range = |namespace| {
        data::encode_namespace_request(
            1,
            &data::NamespaceScopedRange {
                namespace: NamespaceId::named(namespace),
                request: data::RangeRequest {
                    object: object.clone(),
                    offset: 0,
                    len: 8,
                },
            },
        )
        .unwrap()
    };
    let cached = |namespace| {
        data::encode_cached_namespace_request(
            2,
            &data::NamespaceScopedCachedRange {
                namespace: NamespaceId::named(namespace),
                request: data::CachedRangeRequest {
                    object: object.clone(),
                    version: Version::new("v1"),
                    offset: 0,
                    len: 8,
                },
            },
        )
        .unwrap()
    };
    // An admitted eight-byte read consumes eight seconds of credit, beyond
    // the test timeout. Each operation must charge the selected namespace.
    let (header, body) = exchange(&mut stream, range("limited-warm")).await;
    assert!(!header.flags.contains(Flags::ERROR), "{body:?}");
    assert_eq!(body, b"abcdefgh");

    for (frame, expected) in [
        (cached("limited-warm"), DataErrorCode::RateLimited),
        (cached("limited-cold"), DataErrorCode::CacheMiss),
        (range("limited-cold"), DataErrorCode::RateLimited),
    ] {
        let (header, body) = exchange(&mut stream, frame).await;
        assert!(header.flags.contains(Flags::ERROR));
        assert_eq!(data::decode_error_payload(&body).code, expected);
    }
}

#[tokio::test]
async fn tokio_reads_share_admission_with_cache_probes_by_namespace() {
    let root = tempfile::tempdir().unwrap();
    let (worker, obs) = worker(&root, false);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        talon_worker::tokio_conn::handle_conn(stream, worker, obs)
            .await
            .unwrap();
    });
    tokio::time::timeout(Duration::from_secs(5), check_admission(address))
        .await
        .unwrap();
    server.await.unwrap();
}

#[test]
#[ignore = "requires native io_uring"]
fn uring_reads_share_admission_with_cache_probes_by_namespace() {
    // The inline native connection future needs extra stack in debug builds.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let tokio = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            let _entered = tokio.enter();
            let root = tempfile::tempdir().unwrap();
            let (worker, obs) = worker(&root, true);
            monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                .enable_timer()
                .build()
                .unwrap()
                .block_on(async {
                    let ring = talon_uring::LocalRing::enter();
                    let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
                    let address = listener.local_addr().unwrap();
                    let client = tokio.spawn(async move {
                        tokio::time::timeout(Duration::from_secs(5), check_admission(address))
                            .await
                            .unwrap();
                    });
                    let (stream, _) = listener.accept().await.unwrap();
                    let result = talon_worker::uring_conn::handle_conn(stream, worker, obs).await;
                    client.await.unwrap();
                    result.unwrap();
                    ring.drain().await;
                });
        })
        .unwrap()
        .join()
        .unwrap();
}
