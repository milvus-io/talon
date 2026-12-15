#![cfg(feature = "telemetry")]
use opentelemetry::trace::{Status, TracerProvider};
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;
use talon_cache_client::{CoordinatorClient, CoordinatorError};
use talon_core::{Backend, NamespaceId, ObjectId};
use talon_transport::{codec, read_frame, ControlMessage, DataErrorCode};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::layer::SubscriberExt;

#[derive(Clone, Debug, Default)]
struct Capture(Arc<Mutex<Vec<SpanData>>>);
impl SpanExporter for Capture {
    fn export(
        &mut self,
        batch: Vec<SpanData>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = opentelemetry_sdk::error::OTelSdkResult> + Send>,
    > {
        self.0.lock().unwrap().extend(batch);
        Box::pin(async { Ok(()) })
    }
}

async fn capture_rpcs(requests: impl std::future::Future<Output = ()>) -> Vec<SpanData> {
    static CONFIGURE: Once = Once::new();
    CONFIGURE.call_once(|| {
        talon_telemetry::configure(talon_telemetry::Config {
            mode: talon_telemetry::Mode::Standard,
            root_sample_ratio: 1.0,
            ..Default::default()
        })
        .unwrap();
    });
    let capture = Capture::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(capture.clone())
        .build();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("coordinator"))),
    );
    requests.with_subscriber(dispatch).await;
    provider.force_flush().unwrap();
    let mut spans = capture.0.lock().unwrap();
    spans.drain(..).filter(|s| s.name == "talon.rpc").collect()
}

async fn reply(socket: &mut TcpStream, message: &ControlMessage) {
    let (header, _) = read_frame(socket, Duration::from_secs(5)).await.unwrap();
    socket
        .write_all(&codec::encode(header.request_id, message).unwrap())
        .await
        .unwrap();
}

fn assert_rpc_outcome(rpc: &SpanData, expected: &str, status: Status) {
    assert_eq!(rpc.status, status);
    let outcomes: Vec<_> = rpc
        .attributes
        .iter()
        .filter(|a| a.key.as_str() == "talon.outcome")
        .map(|a| a.value.to_string())
        .collect();
    assert_eq!(outcomes, [expected]);
}

#[tokio::test]
async fn negative_ack_marks_fresh_and_reused_rpc_as_errors() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = CoordinatorClient::new(listener.local_addr().unwrap().to_string());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let ack = ControlMessage::Ack {
            ok: false,
            detail: Some("object not found".into()),
        };
        for _ in 0..2 {
            reply(&mut socket, &ack).await;
        }
    });
    let rpcs = capture_rpcs(async {
        let object = ObjectId::new(Backend::S3, "bucket", "object");
        for _ in 0..2 {
            assert!(client
                .stat_object(&object, &NamespaceId::Unattributed)
                .await
                .is_err());
        }
    })
    .await;
    server.await.unwrap();
    assert_eq!(rpcs.len(), 2);
    for rpc in &rpcs {
        assert_rpc_outcome(rpc, "error", Status::error("error"));
    }
}

#[tokio::test]
async fn control_timeout_marks_initial_and_retried_rpc_as_errors() {
    const MESSAGE: &str = "worker metadata deadline exceeded";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = CoordinatorClient::new(listener.local_addr().unwrap().to_string());
    let server = tokio::spawn(async move {
        let timeout = ControlMessage::ControlFailure {
            code: DataErrorCode::Timeout,
            message: MESSAGE.into(),
        };
        let (mut socket, _) = listener.accept().await.unwrap();
        reply(&mut socket, &timeout).await;
        // Close only after the pooled request arrives, forcing the fresh retry.
        read_frame(&mut socket, Duration::from_secs(5))
            .await
            .unwrap();
        drop(socket);
        let (mut retry, _) = listener.accept().await.unwrap();
        reply(&mut retry, &timeout).await;
        reply(
            &mut retry,
            &ControlMessage::ObjectStat {
                size: 42,
                version: "v1".into(),
            },
        )
        .await;
    });
    let rpcs = capture_rpcs(async {
        let object = ObjectId::new(Backend::S3, "bucket", "object");
        for _ in 0..2 {
            let error = talon_telemetry::observe(
                "talon.stat",
                "internal",
                client.stat_object(&object, &NamespaceId::Unattributed),
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("coordinator error: Timeout: {MESSAGE}")
            );
            let CoordinatorError::Remote(remote) = error else {
                panic!("expected remote timeout, got {error:?}");
            };
            assert_eq!(remote.code, DataErrorCode::Timeout);
            assert_eq!(remote.message, MESSAGE);
        }
        let stat = client
            .stat_object(&object, &NamespaceId::Unattributed)
            .await
            .unwrap();
        assert_eq!(stat.size, 42);
    })
    .await;
    server.await.unwrap();
    assert_eq!(rpcs.len(), 4);
    for rpc in &rpcs[..3] {
        assert_rpc_outcome(rpc, "error", Status::error("error"));
    }
    assert_rpc_outcome(&rpcs[3], "success", Status::Unset);
}
