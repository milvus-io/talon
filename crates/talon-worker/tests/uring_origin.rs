//! Native ring acceptance tests. Run explicitly on an io_uring-capable host.
fn data_file_lengths(root: &std::path::Path) -> u64 {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let path = entry.path();
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                data_file_lengths(&path)
            } else if matches!(
                path.extension().and_then(|s| s.to_str()),
                Some("blk" | "page")
            ) {
                meta.len()
            } else {
                0
            }
        })
        .sum()
}

use bytes::Bytes;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use talon_backend::{
    http::{HttpClient, HttpRequest, Method},
    monoio_client::{KernelTlsCapabilities, MonoioClient, TlsMode, TlsVersion},
    S3Backend, S3Config, S3Credentials,
};
use talon_core::{Backend, BlockId, NamespaceId, ObjectId, Version, WorkerConfig};
use talon_transport::data::CachedRangeRequest;
use talon_worker::{page_access_store::CacheRootLock, Worker, WorkerMetrics};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

// Tokio drives the fixture server, DNS and legacy cache maintenance only.
// The tested request future runs on this thread's native ring.
fn on_native_ring(work: impl std::future::Future<Output = ()>) {
    let tokio = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _entered = tokio.enter();
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
        .block_on(async {
            let ring = talon_uring::LocalRing::enter();
            work.await;
            ring.drain().await;
        });
}

struct Origin {
    address: std::net::SocketAddr,
    tls: Arc<rustls::ClientConfig>,
    tls_unrestricted: Arc<rustls::ClientConfig>,
    capabilities: KernelTlsCapabilities,
    negotiated: Arc<AtomicUsize>,
    requests: Arc<AtomicUsize>,
    connections: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Origin {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Origin {
    async fn start(tls: bool) -> Self {
        Self::start_fragmented(tls, None, None).await
    }
    async fn start_fragmented(
        tls: bool,
        version: Option<&'static rustls::SupportedProtocolVersion>,
        fragment: Option<usize>,
    ) -> Self {
        Self::start_controlled(tls, version, fragment, None).await
    }
    async fn start_controlled(
        tls: bool,
        version: Option<&'static rustls::SupportedProtocolVersion>,
        fragment: Option<usize>,
        control: Option<IdleControl>,
    ) -> Self {
        Self::start_suite(tls, version, fragment, control, None, None).await
    }
    async fn start_suite(
        tls: bool,
        version: Option<&'static rustls::SupportedProtocolVersion>,
        fragment: Option<usize>,
        control: Option<IdleControl>,
        suite: Option<rustls::SupportedCipherSuite>,
        body_updates: Option<bool>,
    ) -> Self {
        Self::start_suite_at(
            tls,
            version,
            fragment,
            control,
            suite,
            body_updates,
            "127.0.0.1:0",
        )
        .await
    }
    async fn start_suite_at(
        tls: bool,
        version: Option<&'static rustls::SupportedProtocolVersion>,
        fragment: Option<usize>,
        mut control: Option<IdleControl>,
        suite: Option<rustls::SupportedCipherSuite>,
        body_updates: Option<bool>,
        bind: &str,
    ) -> Self {
        let cert = rcgen::generate_simple_self_signed(vec![
            "localhost".into(),
            "127.0.0.1".into(),
            "::1".into(),
        ])
        .unwrap();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der());
        let mut provider = rustls::crypto::ring::default_provider();
        if let Some(suite) = suite {
            provider.cipher_suites = vec![suite];
        }
        let provider = Arc::new(provider);
        let versions = version.map_or_else(|| rustls::DEFAULT_VERSIONS.to_vec(), |v| vec![v]);
        let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&versions)
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.cert.der().clone()], key.into())
            .unwrap();
        server.max_fragment_size = fragment;
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.cert.der().clone()).unwrap();
        let tls_unrestricted = Arc::new(
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots.clone())
            .with_no_client_auth(),
        );

        let capabilities = KernelTlsCapabilities::probe().await.unwrap();
        let negotiated = Arc::new(AtomicUsize::new(0));
        let negotiated_version = negotiated.clone();
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&versions)
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        let listener = tokio::net::TcpListener::bind(bind).await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let count = requests.clone();
        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = connections.clone();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                socket.set_nodelay(true).unwrap();
                accepted.fetch_add(1, Ordering::SeqCst);
                let acceptor = acceptor.clone();
                let count = count.clone();
                let control = control.take();
                let negotiated = negotiated_version.clone();
                tokio::spawn(async move {
                    if tls {
                        if let Ok(stream) = acceptor.accept(socket).await {
                            negotiated.store(
                                u16::from(stream.get_ref().1.protocol_version().unwrap()) as usize,
                                Ordering::SeqCst,
                            );
                            if let Some(always) = body_updates {
                                respond_with_key_update(stream, count, always).await;
                            } else if let Some(control) = control {
                                controlled_idle(IdleStream::Tls(Box::new(stream)), count, control)
                                    .await;
                            } else {
                                respond(stream, count).await;
                            }
                        }
                    } else if let Some(control) = control {
                        controlled_idle(IdleStream::Plain(socket), count, control).await;
                    } else {
                        respond(socket, count).await;
                    }
                });
            }
        });
        Self {
            address,
            tls: Arc::new(client),
            tls_unrestricted,
            capabilities,
            negotiated,
            requests,
            connections,
            task,
        }
    }
    fn client(&self) -> Arc<MonoioClient> {
        Arc::new(MonoioClient::with_tls_config(self.tls.clone()).with_tls_mode(TlsMode::Rustls))
    }
    fn backend(&self, tls: bool) -> Arc<S3Backend> {
        Arc::new(S3Backend::new(
            S3Config {
                region: "test".into(),
                endpoint: format!("localhost:{}", self.address.port()),
                path_style: true,
                tls,
            },
            S3Credentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            },
            self.client(),
        ))
    }
}

#[derive(Clone, Copy, Debug)]
enum IdleAction {
    WaitForClose,
    Fin,
    Reset,
    CloseNotify,
    KeyUpdate,
    KeyUpdateReconnect,
    PartialRecord,
    TamperedRecord,
}

struct IdleControl {
    action: IdleAction,
    start: tokio::sync::oneshot::Receiver<()>,
    observed: tokio::sync::oneshot::Sender<()>,
}

trait TestIo: AsyncRead + AsyncWrite + Unpin {}
impl<T: AsyncRead + AsyncWrite + Unpin> TestIo for T {}

enum IdleStream {
    Plain(tokio::net::TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>),
}
impl IdleStream {
    fn io(&mut self) -> &mut (dyn TestIo + Send) {
        match self {
            Self::Plain(stream) => stream,
            Self::Tls(stream) => stream.as_mut(),
        }
    }
    fn socket(&self) -> &tokio::net::TcpStream {
        match self {
            Self::Plain(stream) => stream,
            Self::Tls(stream) => stream.get_ref().0,
        }
    }
}

async fn controlled_idle(mut stream: IdleStream, count: Arc<AtomicUsize>, control: IdleControl) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(stream.io().read_u8().await.unwrap());
    }
    count.fetch_add(1, Ordering::SeqCst);
    stream
        .io()
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nabcdefgh")
        .await
        .unwrap();
    stream.io().flush().await.unwrap();
    control.start.await.unwrap();
    match control.action {
        IdleAction::WaitForClose => {}
        IdleAction::Fin => stream.io().shutdown().await.unwrap(),
        IdleAction::Reset => {
            #[allow(deprecated)]
            stream
                .socket()
                .set_linger(Some(std::time::Duration::ZERO))
                .unwrap();
            drop(stream);
            let _ = control.observed.send(());
            return;
        }
        IdleAction::CloseNotify => {
            let IdleStream::Tls(tls) = &mut stream else {
                panic!("TLS required")
            };
            tls.get_mut().1.send_close_notify();
            // Flush only the TLS alert; leave TCP open so this specifically
            // proves the monitor processes TLS close_notify, not just FIN.
            tls.flush().await.unwrap();
        }
        IdleAction::KeyUpdate => {
            let IdleStream::Tls(tls) = &mut stream else {
                panic!("TLS required")
            };
            tls.get_mut().1.refresh_traffic_keys().unwrap();
            tls.flush().await.unwrap();
            // Drive the reciprocal update while no HTTP request is pending.
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(100), tls.read_u8())
                    .await
                    .is_err()
            );
            let _ = control.observed.send(());
            respond(stream.io(), count).await;
            return;
        }
        IdleAction::KeyUpdateReconnect => {
            let IdleStream::Tls(tls) = &mut stream else {
                panic!("TLS required")
            };
            tls.get_mut().1.refresh_traffic_keys().unwrap();
            tls.flush().await.unwrap();
            // The common tail waits for the client's close before signaling.
        }
        IdleAction::TamperedRecord => {
            let IdleStream::Tls(tls) = &mut stream else {
                panic!("TLS required")
            };
            std::io::Write::write_all(&mut tls.get_mut().1.writer(), b"unauthenticated payload")
                .unwrap();
            let mut encrypted = Vec::new();
            tls.get_mut().1.write_tls(&mut encrypted).unwrap();
            *encrypted.last_mut().unwrap() ^= 1;
            tls.get_mut().0.write_all(&encrypted).await.unwrap();
        }
        IdleAction::PartialRecord => {
            let IdleStream::Tls(tls) = &mut stream else {
                panic!("TLS required")
            };
            // Stall halfway through a TLS record header. Checkout must abandon
            // this in-flight idle read instead of reusing its damaged state.
            tls.get_mut().0.write_all(&[23, 3, 3]).await.unwrap();
            let _ = control.observed.send(());
            let mut byte = [0];
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                tls.get_mut().0.read(&mut byte),
            )
            .await;
            return;
        }
    }
    let mut byte = [0];
    let read = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        stream.io().read(&mut byte),
    )
    .await
    .unwrap();
    assert!(
        matches!(read, Ok(0)) || read.is_err(),
        "monitor must close without sending a request"
    );
    let _ = control.observed.send(());
}

#[test]
#[ignore = "requires native io_uring; verifies idle connections close during ring shutdown"]
fn ring_shutdown_closes_idle_origin_connections() {
    let server = tokio::runtime::Runtime::new().unwrap();
    for version in [
        None,
        Some(&rustls::version::TLS12),
        Some(&rustls::version::TLS13),
    ] {
        for _ in 0..2 {
            let (start, ready) = tokio::sync::oneshot::channel();
            let (observed, closed) = tokio::sync::oneshot::channel();
            let origin = server.block_on(Origin::start_controlled(
                version.is_some(),
                version,
                None,
                Some(IdleControl {
                    action: IdleAction::WaitForClose,
                    start: ready,
                    observed,
                }),
            ));
            let client = origin.client();
            let scheme = if version.is_some() { "https" } else { "http" };
            let request = HttpRequest::new(
                Method::Get,
                format!("{scheme}://{}/keepalive", origin.address),
                vec![],
            );
            let worker = std::thread::spawn(move || {
                on_native_ring(async move {
                    assert_eq!(client.execute(request).await.unwrap().body, "abcdefgh");
                    start.send(()).unwrap();
                    // Let the monitor enter its socket readiness wait before
                    // the helper drains and drops the ring.
                    monoio::time::sleep(std::time::Duration::from_millis(10)).await;
                });
            });
            // The server stays alive across ring/thread teardown, so dropping
            // the fixture cannot accidentally close the connection for us.
            server.block_on(async {
                tokio::time::timeout(std::time::Duration::from_secs(3), closed)
                    .await
                    .expect("ring shutdown must close the idle origin connection")
                    .expect("origin must observe closure");
            });
            worker.join().unwrap();
        }
    }
}

#[test]
#[ignore = "requires native io_uring; checks idle EOF and TLS control records"]
fn idle_origin_connections_observe_close_and_preserve_tls_control_records() {
    on_native_ring(async {
        check_idle_connections(
            TlsMode::Rustls,
            &[
                None,
                Some(&rustls::version::TLS12),
                Some(&rustls::version::TLS13),
            ],
        )
        .await;
    });
}

#[test]
#[ignore = "requires native io_uring and kTLS TLS 1.2"]
fn uring_ktls_idle_close_cancellation_and_tampered_record() {
    on_native_ring(async {
        check_idle_connections(TlsMode::Ktls, &[Some(&rustls::version::TLS12)]).await;
    });
}

async fn check_idle_connections(
    mode: TlsMode,
    versions: &[Option<&'static rustls::SupportedProtocolVersion>],
) {
    for &version in versions {
        let tls = version.is_some();
        let mut actions = vec![IdleAction::Fin, IdleAction::Reset];
        if tls {
            actions.extend([
                IdleAction::CloseNotify,
                IdleAction::PartialRecord,
                IdleAction::TamperedRecord,
            ]);
        }
        if version == Some(&rustls::version::TLS13) {
            actions.push(if mode == TlsMode::Ktls {
                IdleAction::KeyUpdateReconnect
            } else {
                IdleAction::KeyUpdate
            });
        }
        for action in actions {
            let (start, ready) = tokio::sync::oneshot::channel();
            let (observed, wait) = tokio::sync::oneshot::channel();
            let origin = Origin::start_controlled(
                tls,
                version,
                None,
                Some(IdleControl {
                    action,
                    start: ready,
                    observed,
                }),
            )
            .await;
            let client = MonoioClient::with_tls_config(origin.tls.clone())
                .with_kernel_tls_capabilities(origin.capabilities.clone())
                .with_tls_mode(mode);
            let request = HttpRequest::new(
                Method::Get,
                format!(
                    "{}://{}/keepalive",
                    if tls { "https" } else { "http" },
                    origin.address
                ),
                vec![],
            );
            assert_eq!(
                client.execute(request.clone()).await.unwrap().body,
                "abcdefgh"
            );
            start.send(()).unwrap();
            // For FIN/close_notify the server waits for the client's close
            // before acknowledging: no next request can trigger detection.
            tokio::time::timeout(std::time::Duration::from_secs(3), wait)
                .await
                .unwrap()
                .unwrap();
            if matches!(action, IdleAction::PartialRecord | IdleAction::Reset) {
                // These events have no protocol acknowledgement. Allow the
                // packet to arrive and the idle monitor to start processing;
                // a close arriving after checkout remains a request error.
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            let response =
                tokio::time::timeout(std::time::Duration::from_secs(2), client.execute(request))
                    .await
                    .unwrap()
                    .unwrap_or_else(|error| panic!("{version:?} {action:?}: {error}"));
            assert_eq!(response.body, "abcdefgh", "{version:?} {action:?}");
            assert_eq!(origin.requests.load(Ordering::SeqCst), 2);
            assert_eq!(
                origin.connections.load(Ordering::SeqCst),
                if matches!(action, IdleAction::KeyUpdate) {
                    1
                } else {
                    2
                },
                "{version:?} {action:?}"
            );
        }
    }
}

// Send an authenticated KeyUpdate halfway through a response. The prefix is
// deliberately different from the normal body, exposing accidental assembly
// across attempts. On old kernels the client must close and start over.
async fn respond_with_key_update(
    mut stream: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    count: Arc<AtomicUsize>,
    always: bool,
) {
    if !always && count.load(Ordering::SeqCst) != 0 {
        respond(stream, count).await;
        return;
    }
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let Ok(byte) = stream.read_u8().await else {
            return;
        };
        request.push(byte);
    }
    count.fetch_add(1, Ordering::SeqCst);
    if stream
        .write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 65536\r\n\r\n")
        .await
        .is_err()
    {
        return;
    }
    if stream.write_all(&vec![b'X'; 16384]).await.is_err() {
        return;
    }
    if stream.flush().await.is_err() {
        return;
    }
    stream.get_mut().1.refresh_traffic_keys().unwrap();
    if stream.flush().await.is_err() {
        return;
    }
    let _ = stream.write_all(&vec![b'Y'; 49152]).await;
    let _ = stream.flush().await;
}

async fn respond<S: AsyncRead + AsyncWrite + Unpin>(mut stream: S, count: Arc<AtomicUsize>) {
    loop {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let Ok(byte) = stream.read_u8().await else {
                return;
            };
            request.push(byte);
            assert!(request.len() < 32768);
        }
        let attempt = count.fetch_add(1, Ordering::SeqCst);
        let request = String::from_utf8(request).unwrap();
        let target = request.split_whitespace().nth(1).unwrap();
        if target == "/echo" {
            let length: usize = request
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(str::to_owned)
                })
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let mut body = vec![0; length];
            stream.read_exact(&mut body).await.unwrap();
            stream
                .write_all(
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\r\n").as_bytes(),
                )
                .await
                .unwrap();
            stream.write_all(&body).await.unwrap();
            stream.flush().await.unwrap();
            continue;
        }
        if target == "/forbidden" {
            stream
                .write_all(
                    b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            stream.flush().await.unwrap();
            return;
        }
        if target == "/stall" {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read_u8()).await;
            return;
        }
        if target.contains("/stall-body") {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 65536\r\n\r\npartial")
                .await
                .unwrap();
            stream.flush().await.unwrap();
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read_u8()).await;
            return;
        }
        if target.contains("/large-") {
            let object_len: usize = target.rsplit("/large-").next().unwrap().parse().unwrap();
            let range = request
                .lines()
                .find_map(|line| {
                    let line = line.to_ascii_lowercase();
                    line.strip_prefix("range: bytes=")
                        .or_else(|| line.strip_prefix("x-ms-range: bytes="))
                        .map(str::to_owned)
                })
                .unwrap();
            let (start, end) = range.split_once('-').unwrap();
            let start: usize = start.parse().unwrap();
            let end: usize = end.parse::<usize>().unwrap().min(object_len - 1);
            let body: Vec<u8> = (start..=end).map(|i| (i % 251) as u8).collect();
            let chunked = target.contains("chunked");
            let framing = if chunked {
                "Transfer-Encoding: chunked".to_owned()
            } else {
                format!("Content-Length: {}", body.len())
            };
            let mut response = format!("HTTP/1.1 206 Partial Content\r\n{framing}\r\nContent-Range: bytes {start}-{end}/{object_len}\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n").into_bytes();
            if chunked {
                for piece in body.chunks(777) {
                    response.extend_from_slice(format!("{:x};test=1\r\n", piece.len()).as_bytes());
                    response.extend_from_slice(piece);
                    response.extend_from_slice(b"\r\n");
                }
                response.extend_from_slice(b"0\r\nX-Test: trailer\r\n\r\n");
            } else {
                response.extend_from_slice(&body);
            }
            stream.write_all(&response).await.unwrap();
            let _ = stream.shutdown().await;
            return;
        }
        if target.starts_with("/concurrent") {
            while count.load(Ordering::SeqCst) < 129 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }
        let keepalive = target.starts_with("/keepalive");
        let response = if target.contains("/retry") && attempt == 0 {
            "HTTP/1.1 503 Slow Down\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned()
        } else if keepalive || target.starts_with("/concurrent") {
            "HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nabcdefgh".to_owned()
        } else if target.starts_with("/chunked") {
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n5\r\ndefgh\r\n0\r\n\r\n".to_owned()
        } else if target.contains("/truncated") {
            "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nabc".to_owned()
        } else if target.starts_with("/error") {
            "HTTP/1.1 503 Slow Down\r\nContent-Length: 5\r\nConnection: close\r\n\r\nretry"
                .to_owned()
        } else if request.starts_with("HEAD ") {
            "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n"
                .to_owned()
        } else {
            let range = request
                .lines()
                .find_map(|line| {
                    let line = line.to_ascii_lowercase();
                    line.strip_prefix("range: bytes=")
                        .or_else(|| line.strip_prefix("x-ms-range: bytes="))
                        .map(str::to_owned)
                })
                .unwrap();
            assert!(request.to_ascii_lowercase().contains("if-match: \"v1\""));
            let (start, end) = range.split_once('-').unwrap();
            let start: usize = start.parse().unwrap();
            let end: usize = end.parse::<usize>().unwrap().min(7);
            let body = &"abcdefgh"[start..=end];
            format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/8\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n{body}", body.len())
        };
        let _ = stream.write_all(response.as_bytes()).await;
        if keepalive {
            continue;
        }
        let _ = stream.shutdown().await;
        break;
    }
}

#[test]
#[ignore = "requires native io_uring; includes verified local HTTPS"]
fn uring_http_tls_framing_and_certificate_validation() {
    on_native_ring(async {
        for tls in [false, true] {
            let origin = Origin::start(tls).await;
            let client = origin.client();
            let url = format!(
                "{}://localhost:{}",
                if tls { "https" } else { "http" },
                origin.address.port()
            );
            let before = origin.connections.load(Ordering::SeqCst);
            for _ in 0..2 {
                let response = client
                    .execute(HttpRequest::new(
                        Method::Get,
                        format!("{url}/keepalive"),
                        vec![],
                    ))
                    .await
                    .unwrap();
                assert_eq!(response.body, "abcdefgh");
            }
            assert_eq!(
                origin.connections.load(Ordering::SeqCst),
                before + 1,
                "must reuse the TCP/TLS connection"
            );
            for (path, status, body) in [("/chunked", 200, "abcdefgh"), ("/error", 503, "retry")] {
                let response = client
                    .execute(HttpRequest {
                        method: Method::Get,
                        url: format!("{url}{path}"),
                        headers: vec![],
                        body: Bytes::new(),
                    })
                    .await
                    .unwrap();
                assert_eq!(response.status, status);
                assert_eq!(response.body, body);
            }
            let head = client
                .execute(HttpRequest {
                    method: Method::Head,
                    url: format!("{url}/head"),
                    headers: vec![],
                    body: Bytes::new(),
                })
                .await
                .unwrap();
            assert!(head.body.is_empty());
            assert_eq!(head.header("content-length"), Some("8"));
            assert!(tokio::time::timeout(
                std::time::Duration::from_millis(100),
                client.execute(HttpRequest::new(
                    Method::Get,
                    format!("{url}/stall"),
                    vec![]
                ))
            )
            .await
            .is_err());
            let response = client
                .execute(HttpRequest::new(
                    Method::Get,
                    format!("{url}/keepalive"),
                    vec![],
                ))
                .await
                .unwrap();
            assert_eq!(
                response.body, "abcdefgh",
                "cancelled socket must never be pooled"
            );
            assert!(client
                .execute(HttpRequest {
                    method: Method::Get,
                    url: format!("{url}/truncated?secret=do-not-leak"),
                    headers: vec![],
                    body: Bytes::new()
                })
                .await
                .unwrap_err()
                .contains("truncated"));
            if tls {
                let untrusted = MonoioClient::new();
                let error = untrusted
                    .execute(HttpRequest {
                        method: Method::Get,
                        url: format!("{url}/chunked?secret=do-not-leak"),
                        headers: vec![],
                        body: Bytes::new(),
                    })
                    .await
                    .unwrap_err();
                assert!(error.contains("certificate"));
                assert!(!error.contains("do-not-leak"));
            }
        }
    });
}

#[test]
#[ignore = "requires native io_uring; exercises S3 HTTPS LOAD and restart"]
fn uring_https_load_whole_paged_namespace_and_recovery() {
    on_native_ring(async {
        let origin = Origin::start(true).await;
        let backend = origin.backend(true);
        for page_size in [0, 4] {
            let root = tempfile::tempdir().unwrap();
            let config = WorkerConfig {
                small_object_threshold_bytes: 0,
                block_size: 8,
                capacity_bytes: 1024 * 1024,
                l1_capacity_bytes: 0,
                l2_page_size_bytes: page_size,
                backend: Some("s3".into()),
                page_tti_hours: 0,
                page_access_checkpoint_interval_minutes: 1,
                ..Default::default()
            };
            let open = || {
                Arc::new(
                    Worker::open_namespaces_with_uring(
                        &config,
                        Arc::new(CacheRootLock::acquire(root.path()).unwrap()),
                        backend.clone(),
                        WorkerMetrics::new(config.capacity_bytes),
                        true,
                    )
                    .unwrap(),
                )
            };
            let runtime = open();
            let named = runtime
                .for_namespace(&NamespaceId::named("experiment"))
                .await
                .unwrap();
            let block = BlockId::new(
                ObjectId::new(Backend::S3, "bucket", "file"),
                0,
                8,
                Version::new("v1"),
            );
            named.load_block(&block, 8).await.unwrap();
            let cached = CachedRangeRequest {
                object: block.object.clone(),
                version: block.version.clone(),
                offset: 0,
                len: 8,
            };
            assert_eq!(
                named.serve_cached(&cached).await.unwrap(),
                Bytes::from_static(b"abcdefgh")
            );
            let requests = origin.requests.load(Ordering::SeqCst);
            named.load_block(&block, 8).await.unwrap();
            assert_eq!(origin.requests.load(Ordering::SeqCst), requests);
            let bad = BlockId::new(
                ObjectId::new(Backend::S3, "bucket", "truncated"),
                0,
                8,
                Version::new("v1"),
            );
            assert!(named.load_block(&bad, 8).await.is_err());
            assert!(named
                .serve_cached(&CachedRangeRequest {
                    object: bad.object,
                    version: bad.version,
                    offset: 0,
                    len: 8
                })
                .await
                .is_err());
            let requests = origin.requests.load(Ordering::SeqCst);
            drop(named);
            drop(runtime);
            let recovered = open();
            let named = recovered
                .for_namespace(&NamespaceId::named("experiment"))
                .await
                .unwrap();
            assert_eq!(
                named.serve_cached(&cached).await.unwrap(),
                Bytes::from_static(b"abcdefgh")
            );
            assert_eq!(origin.requests.load(Ordering::SeqCst), requests);
        }
    });
}

/// The worker's Tokio scheduler is never driven and its blocking pool is blocked.
/// The existing data-plane rings alone complete LOAD and READ.
#[test]
#[ignore = "requires native io_uring; proves complete wire LOAD stays on its ring"]
fn wire_load_and_read_run_without_tokio_scheduler_or_blocking_pool() {
    use std::{
        io::{Read, Write},
        time::Duration,
    };
    use talon_core::{NodeId, NodeInfo, NodeRole};
    use talon_transport::{codec, ControlMessage, FrameHeader, HEADER_LEN};
    use talon_worker::{BlockIndex, InFlightLoads, WorkerObservability};

    struct CheckedHttp(Arc<MonoioClient>);
    #[async_trait::async_trait]
    impl HttpClient for CheckedHttp {
        async fn execute(
            &self,
            request: HttpRequest,
        ) -> Result<talon_backend::HttpResponse, String> {
            let thread = std::thread::current();
            assert!(thread.name().unwrap().starts_with("talon-ring-"));
            assert!(talon_uring::on_ring());
            assert!(request
                .headers
                .iter()
                .any(|(key, _)| key.eq_ignore_ascii_case("authorization")));
            let response = self.0.execute(request).await;
            assert_eq!(thread.id(), std::thread::current().id());
            response
        }
    }
    struct StopWorker {
        stop: Arc<std::sync::atomic::AtomicBool>,
        obs: Arc<WorkerObservability>,
    }
    impl Drop for StopWorker {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            self.obs.begin_shutdown();
        }
    }
    // Keep the independent origin server running, but do not drive the Worker
    // Tokio runtime below. No DNS is required for this IP-literal TLS endpoint.
    let origin_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dormant_tokio = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let _entered = dormant_tokio.enter();
    // Saturate the only blocking worker too: an undriven Tokio scheduler alone
    // does not prevent spawn_blocking from making progress.
    let (release_pool, wait_pool) = std::sync::mpsc::channel::<()>();
    let (pool_ready, wait_pool_ready) = std::sync::mpsc::channel();
    let pool_task = dormant_tokio.spawn_blocking(move || {
        pool_ready.send(()).unwrap();
        let _ = wait_pool.recv();
    });
    wait_pool_ready
        .recv_timeout(Duration::from_secs(5))
        .unwrap();
    for (page_size, l1_capacity) in [(0, 0), (4, 0), (0, 16), (4, 16)] {
        let origin = origin_rt.block_on(Origin::start(true));
        let client = Arc::new(CheckedHttp(Arc::new(MonoioClient::with_tls_config(
            origin.tls.clone(),
        ))));
        let http = Arc::new(talon_backend::RetryingHttpClient::new(
            client,
            talon_backend::retry::RetryConfig {
                max_retries: 1,
                base_delay: Duration::from_millis(10),
                max_delay: Duration::from_millis(10),
                timeout_floor: Duration::from_secs(2),
                min_throughput_bytes_per_sec: 0,
            },
            7,
        ));
        let backend = Arc::new(S3Backend::new(
            S3Config {
                region: "test".into(),
                endpoint: origin.address.to_string(),
                path_style: true,
                tls: true,
            },
            S3Credentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            },
            http,
        ));
        let root = tempfile::tempdir().unwrap();
        let config = WorkerConfig {
            small_object_threshold_bytes: 0,
            block_size: 8,
            capacity_bytes: 1024 * 1024,
            l1_capacity_bytes: l1_capacity,
            l1_page_size_bytes: 4,
            l2_page_size_bytes: page_size,
            backend: Some("s3".into()),
            page_tti_hours: 0,
            ..Default::default()
        };
        let worker = Arc::new(
            Worker::open_namespaces_with_uring(
                &config,
                Arc::new(CacheRootLock::acquire(root.path()).unwrap()),
                backend,
                WorkerMetrics::new(config.capacity_bytes),
                true,
            )
            .unwrap(),
        );
        let obs = Arc::new(
            WorkerObservability::new(
                "test".into(),
                NodeInfo {
                    id: NodeId::new("ring-worker"),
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
        obs.attach_namespace_runtime(&worker);
        obs.readiness().set_backend_ready(true);
        obs.readiness().set_store_ready(true);
        obs.readiness().set_control_registered(true);
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = probe.local_addr().unwrap();
        drop(probe);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let guard = StopWorker {
            stop: stop.clone(),
            obs: obs.clone(),
        };
        let handler = talon_worker::uring_conn::RingConnHandler::new(worker.clone(), obs.clone());
        let admission = talon_worker::ConnectionAdmission::new(8, obs.metrics().clone());
        let handle = dormant_tokio.handle().clone();
        let (finished, wait_finished) = std::sync::mpsc::channel();
        let serving = std::thread::spawn(move || {
            let result = talon_worker::uring_serve::serve_with_shutdown(
                address.to_string(),
                2,
                admission,
                handler,
                handle,
                stop,
            );
            let _ = finished.send(result);
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut socket = loop {
            if let Ok(socket) = std::net::TcpStream::connect(address) {
                break socket;
            }
            assert!(std::time::Instant::now() < deadline, "rings never bound");
            std::thread::sleep(Duration::from_millis(10));
        };
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let block = BlockId::new(
            ObjectId::new(Backend::S3, "bucket", "retry"),
            0,
            8,
            Version::new("v1"),
        );
        for batch in [false, true] {
            let request = if batch {
                ControlMessage::BatchLoad {
                    blocks: vec![talon_transport::LoadBlockRequest {
                        block: BlockId::new(
                            ObjectId::new(Backend::S3, "bucket", "batch"),
                            0,
                            8,
                            Version::new("v1"),
                        ),
                        len: 8,
                    }],
                }
            } else {
                ControlMessage::LoadBlock {
                    block: block.clone(),
                    len: 8,
                }
            };
            socket
                .write_all(&codec::encode(7, &request).unwrap())
                .unwrap();
            let mut header = [0; HEADER_LEN];
            socket.read_exact(&mut header).unwrap();
            let parsed = FrameHeader::decode(&header).unwrap();
            let mut response = header.to_vec();
            response.resize(HEADER_LEN + parsed.length as usize, 0);
            socket.read_exact(&mut response[HEADER_LEN..]).unwrap();
            match codec::decode(&response).unwrap().1 {
                ControlMessage::Ack { ok, detail } if !batch => assert!(ok, "{detail:?}"),
                ControlMessage::BatchLoadResult { failures } if batch => {
                    assert!(failures.is_empty(), "{failures:?}")
                }
                other => panic!("unexpected LOAD result: {other:?}"),
            }
        }
        assert_eq!(
            worker.default_runtime().resident_bytes(),
            data_file_lengths(root.path())
        );
        assert_eq!(
            origin.requests.load(Ordering::SeqCst),
            3,
            "one 503 retry plus two successful ranges"
        );
        // Cold/warm sendfile descriptors, cache-only byte reads, L1 promotion,
        // origin miss, and a paged partial hit all run with the pools unavailable.
        use talon_transport::data::{self, RangeRequest, VersionedRangeRequest};
        let mut read = |object: &str, len: u64, cached: bool, versioned: bool| {
            let object = ObjectId::new(Backend::S3, "bucket", object);
            let range = RangeRequest {
                object: object.clone(),
                offset: 0,
                len,
            };
            let frame = if cached {
                data::encode_cached_request(
                    9,
                    &CachedRangeRequest {
                        object,
                        version: Version::new("v1"),
                        offset: 0,
                        len,
                    },
                )
                .unwrap()
            } else if versioned {
                data::encode_versioned_request(
                    9,
                    &VersionedRangeRequest {
                        request: range,
                        version: Version::new("v1"),
                        object_len: 8,
                    },
                )
                .unwrap()
            } else {
                data::encode_request(9, &range).unwrap()
            };
            socket.write_all(&frame).unwrap();
            let mut header = [0; HEADER_LEN];
            socket.read_exact(&mut header).unwrap();
            let parsed = FrameHeader::decode(&header).unwrap();
            assert_eq!(parsed.msg_type, talon_transport::MsgType::GetRange);
            let mut bytes = vec![0; parsed.length as usize];
            socket.read_exact(&mut bytes).unwrap();
            assert_eq!(bytes, b"abcdefgh"[..len as usize]);
        };
        read("retry", 8, false, true);
        read("retry", 8, false, true);
        read("retry", 8, true, true);
        read("read-miss", 4, false, true);
        read("read-miss", 8, false, true);
        read("read-miss", 8, true, true);
        read("regular-read", 8, false, false);
        drop(socket);
        drop(guard);
        wait_finished
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        serving.join().unwrap();
    }
    drop(release_pool);
    dormant_tokio.block_on(pool_task).unwrap();
}

#[test]
#[ignore = "requires native io_uring and O_DIRECT; checks fixed/chunked plaintext/TLS allocations"]
fn aligned_http_bodies_and_paged_commits_preserve_payload() {
    on_native_ring(async {
        for tls in [false, true] {
            let origin = Origin::start(tls).await;
            let client = origin.client();
            let probe_root = tempfile::tempdir().unwrap();
            let alignment = talon_uring::DirectIoAlignment::probe(probe_root.path()).unwrap();
            let scheme = if tls { "https" } else { "http" };
            for chunked in [false, true] {
                let kind = if chunked { "chunked" } else { "fixed" };
                for range_header in ["Range", "x-ms-range"] {
                    for len in [4095, 4096, 8192, 12289] {
                        let page_size = std::num::NonZeroUsize::new(4096).unwrap();
                        let response = talon_uring::Download::capture_paged(
                            Some(alignment),
                            0,
                            len,
                            page_size,
                            async {
                                Ok::<_, String>(
                                    client
                                        .execute(HttpRequest::new(
                                            Method::Get,
                                            format!(
                                                "{scheme}://{}/{kind}/large-{len}",
                                                origin.address
                                            ),
                                            vec![(
                                                range_header.into(),
                                                format!("bytes=0-{}", len - 1),
                                            )],
                                        ))
                                        .await?
                                        .body,
                                )
                            },
                        )
                        .await
                        .unwrap();
                        assert_eq!(response.as_ptr() as usize % alignment.memory(), 0);
                        let expected: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
                        assert_eq!(&response[..], expected);
                        assert_eq!(
                            response
                                .slice(0..len.min(4096))
                                .page_checksum(0, len.min(4096) as u64),
                            None
                        );
                    }
                }
                for (page_size, l1_capacity) in [(0, 0), (0, 65536), (4096, 0), (4096, 65536)] {
                    let root = tempfile::tempdir().unwrap();
                    let config = WorkerConfig {
                        small_object_threshold_bytes: 0,
                        block_size: 16384,
                        capacity_bytes: 131072,
                        l1_capacity_bytes: l1_capacity,
                        l1_page_size_bytes: 4096,
                        l2_page_size_bytes: page_size,
                        backend: Some("s3".into()),
                        page_tti_hours: 0,
                        ..Default::default()
                    };
                    let backend = origin.backend(tls);
                    let open = || {
                        Worker::open_namespaces_with_uring(
                            &config,
                            Arc::new(CacheRootLock::acquire(root.path()).unwrap()),
                            backend.clone(),
                            WorkerMetrics::new(131072),
                            true,
                        )
                        .unwrap()
                    };
                    let worker = open();
                    let runtime = worker.default_runtime();
                    let alignment = talon_uring::DirectIoAlignment::probe(root.path()).unwrap();
                    for len in [8192, 12289] {
                        let block = BlockId::new(
                            ObjectId::new(Backend::S3, kind, format!("large-{len}")),
                            0,
                            16384,
                            Version::new("v1"),
                        );
                        runtime.load_block(&block, len).await.unwrap();
                        let request = CachedRangeRequest {
                            object: block.object,
                            version: block.version,
                            offset: 0,
                            len,
                        };
                        let expected: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
                        assert_eq!(runtime.serve_cached(&request).await.unwrap(), expected);
                    }
                    assert_eq!(runtime.resident_bytes(), data_file_lengths(root.path()));
                    fn check_files(dir: &std::path::Path, alignment: usize) -> usize {
                        let mut count = 0;
                        for entry in std::fs::read_dir(dir).unwrap() {
                            let path = entry.unwrap().path();
                            if path.is_dir() {
                                count += check_files(&path, alignment);
                            } else if matches!(
                                path.extension().and_then(|s| s.to_str()),
                                Some("blk" | "page")
                            ) {
                                let len = std::fs::metadata(&path).unwrap().len();
                                assert_eq!(len % alignment as u64, 0, "{}", path.display());
                                #[cfg(target_os = "linux")]
                                {
                                    use std::os::{fd::AsRawFd, unix::fs::MetadataExt};
                                    let file = std::fs::OpenOptions::new()
                                        .write(true)
                                        .open(&path)
                                        .unwrap();
                                    // SAFETY: the descriptor stays open for the call.
                                    let result = unsafe {
                                        libc::fallocate(
                                            file.as_raw_fd(),
                                            libc::FALLOC_FL_KEEP_SIZE,
                                            1 << 20,
                                            1 << 20,
                                        )
                                    };
                                    assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
                                    let metadata = file.metadata().unwrap();
                                    assert_eq!(metadata.len(), len);
                                    assert!(metadata.blocks() * 512 > len);
                                }
                                count += 1;
                            }
                        }
                        count
                    }
                    assert_eq!(
                        check_files(root.path(), alignment.offset()),
                        if page_size == 0 { 2 } else { 6 }
                    );
                    drop(worker);
                    let recovered_worker = open();
                    let recovered = recovered_worker.default_runtime();
                    assert_eq!(recovered.resident_bytes(), data_file_lengths(root.path()));
                    let count = origin.requests.load(Ordering::SeqCst);
                    let request = CachedRangeRequest {
                        object: ObjectId::new(Backend::S3, kind, "large-12289"),
                        version: Version::new("v1"),
                        offset: 0,
                        len: 12289,
                    };
                    let expected: Vec<u8> = (0..12289).map(|i| (i % 251) as u8).collect();
                    assert_eq!(recovered.serve_cached(&request).await.unwrap(), expected);
                    let tail = CachedRangeRequest {
                        offset: 12288,
                        len: 1,
                        ..request
                    };
                    assert_eq!(
                        recovered.serve_cached(&tail).await.unwrap(),
                        &expected[12288..]
                    );
                    assert_eq!(origin.requests.load(Ordering::SeqCst), count);
                    if l1_capacity > 0 {
                        assert_eq!(recovered.l1_resident_bytes(), 12289);
                    }
                }
            }
        }
    });
}

#[test]
#[ignore = "requires native io_uring; fragmented TLS 1.2/1.3 application records"]
fn fragmented_tls_records_and_body_cancellation() {
    on_native_ring(async {
        let probe_root = tempfile::tempdir().unwrap();
        let alignment = talon_uring::DirectIoAlignment::probe(probe_root.path()).unwrap();
        for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
            let origin = Origin::start_fragmented(true, Some(version), Some(256)).await;
            let client = origin.client();
            for kind in ["fixed", "chunked"] {
                for len in [65536, 65539] {
                    let body = talon_uring::Download::capture(Some(alignment), async {
                        Ok::<_, String>(
                            client
                                .execute(HttpRequest::new(
                                    Method::Get,
                                    format!("https://{}/{kind}/large-{len}", origin.address),
                                    vec![("Range".into(), format!("bytes=0-{}", len - 1))],
                                ))
                                .await?
                                .body,
                        )
                    })
                    .await
                    .unwrap();
                    assert_eq!(body.as_ptr() as usize % alignment.memory(), 0);
                    assert_eq!(body.len(), len);
                    assert!(body.iter().enumerate().all(|(i, b)| *b == (i % 251) as u8));
                }
            }
            for _ in 0..8 {
                assert!(tokio::time::timeout(
                    std::time::Duration::from_millis(30),
                    client.execute(HttpRequest::new(
                        Method::Get,
                        format!("https://{}/stall-body", origin.address),
                        vec![]
                    ))
                )
                .await
                .is_err());
            }
            let response = client
                .execute(HttpRequest::new(
                    Method::Get,
                    format!("https://{}/keepalive", origin.address),
                    vec![],
                ))
                .await
                .unwrap();
            assert_eq!(response.body, "abcdefgh");
        }
    });
}

#[test]
#[ignore = "requires native io_uring; small client TLS fragments during PUT"]
fn small_client_tls_fragments_preserve_put_bodies() {
    on_native_ring(async {
        for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
            let origin = Origin::start_fragmented(true, Some(version), None).await;
            for fragment in [32, 256] {
                let mut config = (*origin.tls).clone();
                config.max_fragment_size = Some(fragment);
                let client = MonoioClient::with_tls_config(Arc::new(config));
                for len in [16_384, 65_539] {
                    let body = Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>());
                    let response = client
                        .execute(HttpRequest::with_body(
                            Method::Put,
                            format!("https://{}/echo", origin.address),
                            vec![],
                            body.clone(),
                        ))
                        .await
                        .unwrap();
                    assert_eq!(response.status, 200);
                    assert_eq!(
                        response.body, body,
                        "{version:?}, fragment={fragment}, len={len}"
                    );
                }
            }
        }
    });
}

#[test]
#[ignore = "requires native io_uring; works with or without kernel TLS"]
fn uring_ktls_auto_preserves_tls_and_rejects_untrusted_certificates() {
    on_native_ring(async {
        use rustls::crypto::ring::cipher_suite::*;
        for (version, suite) in [
            (
                &rustls::version::TLS12,
                TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
            ),
            (
                &rustls::version::TLS12,
                TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
            ),
            (&rustls::version::TLS13, TLS13_AES_128_GCM_SHA256),
            (&rustls::version::TLS13, TLS13_AES_256_GCM_SHA384),
            (&rustls::version::TLS13, TLS13_CHACHA20_POLY1305_SHA256),
        ] {
            let origin =
                Origin::start_suite(true, Some(version), None, None, Some(suite), None).await;

            let client = MonoioClient::with_tls_config(origin.tls.clone())
                .with_kernel_tls_capabilities(origin.capabilities.clone());
            let request = HttpRequest::new(
                Method::Get,
                format!("https://{}/keepalive", origin.address),
                vec![],
            );
            for _ in 0..3 {
                assert_eq!(
                    client.execute(request.clone()).await.unwrap().body,
                    "abcdefgh"
                );
            }
            assert_eq!(
                origin.connections.load(Ordering::SeqCst),
                1,
                "probe must preserve the authenticated connection"
            );
            let untrusted =
                MonoioClient::new().with_kernel_tls_capabilities(origin.capabilities.clone());
            assert!(untrusted
                .execute(request)
                .await
                .unwrap_err()
                .contains("certificate"));
        }
    });
}

#[test]
#[ignore = "requires native io_uring and kTLS TLS 1.2 AES128-GCM"]
fn uring_ktls_required_tls12_streams_page_checksums() {
    on_native_ring(async {
        use rustls::crypto::ring::cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256;
        use std::num::NonZeroUsize;
        use xxhash_rust::xxh3::xxh3_64;

        let origin = Origin::start_suite(
            true,
            Some(&rustls::version::TLS12),
            None,
            None,
            Some(TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
            None,
        )
        .await;
        let client = MonoioClient::with_tls_config(origin.tls.clone())
            .with_kernel_tls_capabilities(origin.capabilities.clone())
            .with_tls_mode(TlsMode::Ktls);
        let root = tempfile::tempdir().unwrap();
        let alignment = talon_uring::DirectIoAlignment::probe(root.path()).unwrap();
        let page_size = NonZeroUsize::new(32 * 1024).unwrap();
        let offset = 65_536_u64;
        let len = 128 * 1024 + 517;
        let end = offset + len as u64;
        let expected: Vec<_> = (offset..end).map(|i| (i % 251) as u8).collect();
        for kind in ["fixed", "chunked"] {
            let body = talon_uring::Download::capture_paged(
                Some(alignment),
                offset,
                len,
                page_size,
                async {
                    let response = client
                        .execute(HttpRequest::new(
                            Method::Get,
                            format!("https://{}/{kind}/large-{end}", origin.address),
                            vec![("Range".into(), format!("bytes={offset}-{}", end - 1))],
                        ))
                        .await?;
                    assert_eq!(response.status, 206);
                    Ok::<_, String>(response.body)
                },
            )
            .await
            .unwrap();
            assert_eq!(&body[..], expected);
            for (i, expected) in expected.chunks(page_size.get()).enumerate() {
                let start = i * page_size.get();
                let page = body.slice(start..start + expected.len());
                assert_eq!(
                    page.page_checksum(offset + start as u64, expected.len() as u64),
                    Some(xxh3_64(expected))
                );
                assert_eq!(page.as_ptr(), body.as_ptr().wrapping_add(start));
                let file = root.path().join(format!("{kind}-{i}"));
                talon_uring::atomic_write_payload(&file, page, alignment)
                    .await
                    .unwrap();
                let stored = std::fs::read(file).unwrap();
                assert_eq!(stored.len(), alignment.round_len(expected.len()).unwrap());
                assert_eq!(&stored[..expected.len()], expected);
                assert!(stored[expected.len()..].iter().all(|&byte| byte == 0));
            }
        }
    });
}

#[test]
#[ignore = "requires native io_uring and kTLS TLS 1.2/1.3 with TLS_RX_EXPECT_NO_PAD"]
fn uring_ktls_required_receives_directly_and_commits_cache() {
    on_native_ring(async {
        use rustls::crypto::ring::cipher_suite::*;
        for (version, suite) in [
            (
                &rustls::version::TLS12,
                TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
            ),
            (
                &rustls::version::TLS12,
                TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
            ),
            (
                &rustls::version::TLS12,
                TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
            ),
            (&rustls::version::TLS13, TLS13_AES_128_GCM_SHA256),
            (&rustls::version::TLS13, TLS13_AES_256_GCM_SHA384),
            (&rustls::version::TLS13, TLS13_CHACHA20_POLY1305_SHA256),
        ] {
            let origin =
                Origin::start_suite(true, Some(version), Some(256), None, Some(suite), None).await;

            let client = MonoioClient::with_tls_config(origin.tls.clone())
                .with_kernel_tls_capabilities(origin.capabilities.clone())
                .with_tls_mode(TlsMode::Ktls);
            let root = tempfile::tempdir().unwrap();
            let alignment = talon_uring::DirectIoAlignment::probe(root.path()).unwrap();
            for kind in ["fixed", "chunked"] {
                for len in [4095, 4096, 65536, 65539] {
                    let payload = talon_uring::Download::capture(Some(alignment), async {
                        Ok::<_, String>(
                            client
                                .execute(HttpRequest::new(
                                    Method::Get,
                                    format!("https://{}/{kind}/large-{len}", origin.address),
                                    vec![("Range".into(), format!("bytes=0-{}", len - 1))],
                                ))
                                .await?
                                .body,
                        )
                    })
                    .await
                    .unwrap();
                    assert_eq!(payload.as_ptr() as usize % alignment.memory(), 0);
                    let expected: Vec<_> = (0..len).map(|i| (i % 251) as u8).collect();
                    assert_eq!(&payload[..], expected);
                    let path = root.path().join(format!("{kind}-{len}"));
                    let target = path.clone();
                    talon_uring::atomic_write_payload(&target, payload, alignment)
                        .await
                        .unwrap();
                    let stored = std::fs::read(path).unwrap();
                    assert_eq!(stored.len(), alignment.round_len(len).unwrap());
                    assert_eq!(&stored[..len], expected);
                    assert!(stored[len..].iter().all(|byte| *byte == 0));
                }
            }
            assert!(client
                .execute(HttpRequest::new(
                    Method::Get,
                    format!("https://{}/truncated", origin.address),
                    vec![]
                ))
                .await
                .is_err());
            for _ in 0..4 {
                assert!(tokio::time::timeout(
                    std::time::Duration::from_millis(30),
                    client.execute(HttpRequest::new(
                        Method::Get,
                        format!("https://{}/stall-body", origin.address),
                        vec![]
                    ))
                )
                .await
                .is_err());
            }
            let request = HttpRequest::new(
                Method::Get,
                format!("https://{}/keepalive", origin.address),
                vec![],
            );
            let before = origin.connections.load(Ordering::SeqCst);
            for _ in 0..3 {
                assert_eq!(
                    client.execute(request.clone()).await.unwrap().body,
                    "abcdefgh"
                );
            }
            assert_eq!(origin.connections.load(Ordering::SeqCst), before + 1);
        }
    });
}

#[test]
#[ignore = "requires native io_uring and kTLS TLS 1.3 key replacement (newer kernels)"]
fn uring_ktls_tls13_key_update() {
    on_native_ring(async {
        let (start, ready) = tokio::sync::oneshot::channel();
        let (observed, wait) = tokio::sync::oneshot::channel();
        let origin = Origin::start_controlled(
            true,
            Some(&rustls::version::TLS13),
            None,
            Some(IdleControl {
                action: IdleAction::KeyUpdate,
                start: ready,
                observed,
            }),
        )
        .await;
        let client = MonoioClient::with_tls_config(origin.tls.clone())
            .with_kernel_tls_capabilities(origin.capabilities.clone())
            .with_tls_mode(TlsMode::Ktls);
        let request = HttpRequest::new(
            Method::Get,
            format!("https://{}/keepalive", origin.address),
            vec![],
        );
        assert_eq!(
            client.execute(request.clone()).await.unwrap().body,
            "abcdefgh"
        );
        start.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), wait)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(client.execute(request).await.unwrap().body, "abcdefgh");
        assert_eq!(origin.connections.load(Ordering::SeqCst), 1);
    });
}

#[test]
#[ignore = "requires native io_uring; verifies startup snapshot and version policy"]
fn uring_tls_startup_policy_and_endpoint_floor() {
    on_native_ring(async {
        let origin = Origin::start(true).await;
        let endpoint = format!("https://{}", origin.address);
        let request = HttpRequest::new(Method::Get, format!("{endpoint}/keepalive"), vec![]);
        let client = MonoioClient::with_tls_config(origin.tls.clone())
            .with_kernel_tls_capabilities(origin.capabilities.clone());
        for _ in 0..3 {
            assert_eq!(
                client.execute(request.clone()).await.unwrap().body,
                "abcdefgh"
            );
        }
        assert_eq!(origin.connections.load(Ordering::SeqCst), 1);
        if let Ok(expected) = std::env::var("TALON_TEST_EXPECT_AUTO_TLS") {
            let expected = match expected.as_str() {
                "1.2" => 0x303,
                "1.3" => 0x304,
                _ => panic!("invalid expected version"),
            };
            assert_eq!(origin.negotiated.load(Ordering::SeqCst), expected);
        }
        let before_connections = origin.connections.load(Ordering::SeqCst);
        let before_requests = origin.requests.load(Ordering::SeqCst);
        let untrusted =
            MonoioClient::new().with_kernel_tls_capabilities(origin.capabilities.clone());
        assert!(untrusted
            .execute(request.clone())
            .await
            .unwrap_err()
            .contains("certificate"));
        assert_eq!(
            origin.connections.load(Ordering::SeqCst),
            before_connections + 1
        );
        assert_eq!(origin.requests.load(Ordering::SeqCst), before_requests);
        // Unknown/unavailable kernel capabilities use normal highest-version TLS.
        let fallback = MonoioClient::with_tls_config(origin.tls.clone());
        assert_eq!(
            fallback.execute(request.clone()).await.unwrap().body,
            "abcdefgh"
        );
        assert_eq!(origin.negotiated.load(Ordering::SeqCst), 0x304);

        // The endpoint floor survives auto selection and isolates connection pools.
        let minimum = MonoioClient::with_tls_config(origin.tls.clone())
            .with_kernel_tls_capabilities(origin.capabilities.clone())
            .with_endpoint_tls_min_version(&endpoint, TlsVersion::Tls13)
            .unwrap();
        assert_eq!(minimum.execute(request).await.unwrap().body, "abcdefgh");
        assert_eq!(origin.negotiated.load(Ordering::SeqCst), 0x304);

        // A policy-level HTTP denial is returned as-is, never renegotiated/replayed.
        let before = origin.requests.load(Ordering::SeqCst);
        let response = client
            .execute(HttpRequest::new(
                Method::Get,
                format!("{endpoint}/forbidden"),
                vec![],
            ))
            .await
            .unwrap();
        assert_eq!(response.status, 403);
        assert_eq!(origin.requests.load(Ordering::SeqCst), before + 1);

        // A TLS 1.3-only peer rejects a TLS 1.2 preference on older kTLS kernels.
        // Auto must retry with normal allowed versions before sending HTTP once.
        let only13 = Origin::start_fragmented(true, Some(&rustls::version::TLS13), None).await;
        let client = MonoioClient::with_tls_config(only13.tls_unrestricted.clone())
            .with_kernel_tls_capabilities(only13.capabilities.clone());
        assert_eq!(
            client
                .execute(HttpRequest::new(
                    Method::Get,
                    format!("https://{}/keepalive", only13.address),
                    vec![]
                ))
                .await
                .unwrap()
                .body,
            "abcdefgh"
        );
        assert_eq!(only13.negotiated.load(Ordering::SeqCst), 0x304);
        assert_eq!(only13.requests.load(Ordering::SeqCst), 1);
        if std::env::var("TALON_TEST_EXPECT_AUTO_TLS").as_deref() == Ok("1.2") {
            assert_eq!(only13.connections.load(Ordering::SeqCst), 2);
        }

        let only12 = Origin::start_fragmented(true, Some(&rustls::version::TLS12), None).await;
        let client = MonoioClient::with_tls_config(only12.tls_unrestricted.clone())
            .with_kernel_tls_capabilities(only12.capabilities.clone())
            .with_tls_min_version(TlsVersion::Tls13)
            .with_endpoint_tls_min_version(
                &format!("https://{}", only12.address),
                TlsVersion::Tls12,
            )
            .unwrap();
        assert!(client
            .execute(HttpRequest::new(
                Method::Get,
                format!("https://{}/keepalive", only12.address),
                vec![]
            ))
            .await
            .is_err());
        assert_eq!(only12.requests.load(Ordering::SeqCst), 0);
        assert_eq!(only12.negotiated.load(Ordering::SeqCst), 0);
    });
}

#[test]
#[ignore = "requires native io_uring and IPv6 loopback; verifies the endpoint TLS floor on the wire"]
fn uring_ipv6_endpoint_floor_rejects_tls12_for_both_address_spellings() {
    on_native_ring(async {
        for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
            let origin =
                Origin::start_suite_at(true, Some(version), None, None, None, None, "[::1]:0")
                    .await;
            let port = origin.address.port();
            let endpoint = format!("https://[0:0:0:0:0:0:0:1]:{port}");
            let unrestricted = MonoioClient::with_tls_config(origin.tls_unrestricted.clone())
                .with_tls_mode(TlsMode::Rustls);
            // Establish that the expanded IP, its certificate, and the server
            // are usable before attributing a rejection to the endpoint policy.
            assert_eq!(
                unrestricted
                    .execute(HttpRequest::new(
                        Method::Get,
                        format!("{endpoint}/keepalive"),
                        vec![],
                    ))
                    .await
                    .unwrap()
                    .body,
                "abcdefgh"
            );
            let restricted = MonoioClient::with_tls_config(origin.tls_unrestricted.clone())
                .with_tls_mode(TlsMode::Rustls)
                .with_endpoint_tls_min_version(&endpoint, TlsVersion::Tls13)
                .unwrap();
            let before = origin.requests.load(Ordering::SeqCst);
            for host in ["[0:0:0:0:0:0:0:1]", "[::1]"] {
                let response = restricted
                    .execute(HttpRequest::new(
                        Method::Get,
                        format!("https://{host}:{port}/keepalive"),
                        vec![],
                    ))
                    .await;
                if version == &rustls::version::TLS12 {
                    assert!(
                        response.is_err(),
                        "TLS 1.3 endpoint floor was ignored for {host}"
                    );
                    assert_eq!(origin.requests.load(Ordering::SeqCst), before);
                } else {
                    assert_eq!(response.unwrap().body, "abcdefgh");
                }
            }
        }
    });
}

#[test]
#[ignore = "requires native io_uring and public AWS S3 network access; no credentials"]
fn uring_live_s3_tls_policy() {
    on_native_ring(async {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("talon_backend=debug")
            .try_init();

        let capabilities = KernelTlsCapabilities::probe().await.unwrap();
        for minimum in [TlsVersion::Tls12, TlsVersion::Tls13] {
            let client = MonoioClient::new()
                .with_kernel_tls_capabilities(capabilities.clone())
                .with_tls_min_version(minimum);
            let response = client
                .execute(HttpRequest::new(
                    Method::Head,
                    "https://s3.us-east-1.amazonaws.com/".into(),
                    vec![],
                ))
                .await
                .unwrap();
            assert!(
                (200..500).contains(&response.status),
                "unexpected S3 status {}",
                response.status
            );
            eprintln!(
                "S3 unsigned HEAD: minimum={minimum:?} status={}",
                response.status
            );
        }
    });
}

#[test]
#[ignore = "requires kTLS TLS 1.3 without key replacement, e.g. validation Linux 6.2"]
fn uring_ktls_tls13_reconnect_without_key_update() {
    on_native_ring(async {
        check_idle_connections(TlsMode::Ktls, &[Some(&rustls::version::TLS13)]).await;
        for (always, method) in [
            (false, Method::Get),
            (true, Method::Get),
            (false, Method::Post),
        ] {
            let origin = Origin::start_suite(
                true,
                Some(&rustls::version::TLS13),
                None,
                None,
                None,
                Some(always),
            )
            .await;

            let client = MonoioClient::with_tls_config(origin.tls.clone())
                .with_kernel_tls_capabilities(origin.capabilities.clone())
                .with_tls_mode(TlsMode::Ktls); // A rustls reconnect must not satisfy this test.
            let root = tempfile::tempdir().unwrap();
            let alignment = talon_uring::DirectIoAlignment::probe(root.path()).unwrap();
            let result = talon_uring::Download::capture(Some(alignment), async {
                Ok::<_, String>(
                    client
                        .execute(HttpRequest::new(
                            method,
                            format!("https://{}/fixed/large-65536", origin.address),
                            vec![("Range".into(), "bytes=0-65535".into())],
                        ))
                        .await?
                        .body,
                )
            })
            .await;
            if !always && matches!(method, Method::Get) {
                let payload = result.unwrap();
                let expected: Vec<_> = (0..65536).map(|i| (i % 251) as u8).collect();
                assert_eq!(&payload[..], expected);
                assert_eq!(payload.as_ptr() as usize % alignment.memory(), 0);
                let path = root.path().join("reconnected");
                let target = path.clone();
                talon_uring::atomic_write_payload(&target, payload, alignment)
                    .await
                    .unwrap();
                let stored = std::fs::read(path).unwrap();
                assert_eq!(stored.len(), alignment.round_len(expected.len()).unwrap());
                assert_eq!(&stored[..expected.len()], expected);
                assert!(stored[expected.len()..].iter().all(|byte| *byte == 0));
            } else {
                assert!(
                    result.is_err(),
                    "repeated KeyUpdate/non-idempotent request must fail"
                );
            }
            let attempts = if matches!(method, Method::Get) { 2 } else { 1 };
            assert_eq!(origin.requests.load(Ordering::SeqCst), attempts);
            assert_eq!(origin.connections.load(Ordering::SeqCst), attempts);
            assert_eq!(origin.negotiated.load(Ordering::SeqCst), 0x304);
        }
    });
}

#[test]
#[ignore = "requires native io_uring; regression for the removed executor limit"]
fn origin_requests_are_not_capped_at_128() {
    on_native_ring(async {
        let origin = Origin::start(true).await;
        let client = origin.client();
        let request = HttpRequest::new(
            Method::Get,
            format!("https://127.0.0.1:{}/concurrent", origin.address.port()),
            vec![],
        );
        let requests = (0..129).map(|_| client.execute(request.clone()));
        let responses = monoio::time::timeout(
            std::time::Duration::from_secs(10),
            futures::future::join_all(requests),
        )
        .await
        .unwrap();
        for response in responses {
            assert_eq!(response.unwrap().body, "abcdefgh");
        }
        assert_eq!(origin.requests.load(Ordering::SeqCst), 129);
    });
}

#[tokio::test]
async fn native_origin_rejects_non_ring_callers() {
    let error = MonoioClient::new()
        .execute(HttpRequest::new(
            Method::Get,
            "https://127.0.0.1:1/".into(),
            vec![],
        ))
        .await
        .unwrap_err();
    assert!(
        error.contains("requires an existing Monoio ring"),
        "{error}"
    );
}
