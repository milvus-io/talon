#![cfg(feature = "recording")]

use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;
use std::sync::atomic::{AtomicUsize, Ordering};
use talon_telemetry::{
    configure, current_carrier, enabled, v2_enabled, Config, Mode, Operation, TraceContext,
    TraceParent,
};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::{layer::SubscriberExt, Layer};

#[derive(Clone, Default)]
struct SpanCount(std::sync::Arc<AtomicUsize>);

impl<S: tracing::Subscriber> Layer<S> for SpanCount {
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        _id: &tracing::span::Id,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if attrs.metadata().target() == "talon_telemetry" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn assert_neutral(parent: &TraceContext) {
    assert!(!enabled());
    assert!(!v2_enabled("peer"));
    assert!(current_carrier().is_none());
    for source in [
        TraceParent::Inherit,
        TraceParent::Explicit(parent),
        TraceParent::Root,
    ] {
        let operation = Operation::new("neutral", "client", source);
        assert!(operation.carrier().is_none());
        assert!(!operation.is_recording());
    }
}

async fn assert_propagating(parent: &TraceContext, record: bool, sampled: &TraceContext) {
    Operation::request(Some(parent.clone()), record)
        .scope(async {
            for _ in 0..3 {
                assert!(enabled());
                assert!(v2_enabled("peer"));
                assert!(!v2_enabled("other"));
                assert_eq!(current_carrier().as_ref(), Some(parent));
                for (source, expected) in [
                    (TraceParent::Inherit, parent),
                    (TraceParent::Explicit(sampled), sampled),
                ] {
                    let child = Operation::new("propagate", "client", source);
                    assert!(!child.is_recording());
                    assert_eq!(child.carrier(), Some(expected));
                }
                let root = Operation::new("root", "internal", TraceParent::Root);
                root.in_scope(|| assert_neutral(parent));
                Operation::request(None, true).in_scope(|| assert_neutral(parent));
                assert_eq!(current_carrier().as_ref(), Some(parent));
                tokio::task::yield_now().await;
            }
        })
        .await;
}

#[tokio::test]
async fn explicit_admission_is_poll_local_and_controls_recording() {
    configure(Config {
        mode: Mode::RequestScoped,
        max_spans_per_request: 1,
        v2_endpoints: vec!["peer".into()],
        ..Config::default()
    })
    .unwrap();
    let provider = SdkTracerProvider::builder().build();
    let spans = SpanCount::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(spans.clone())
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("request-scope"))),
    );
    let sampled = TraceContext::from_w3c(
        "00-11111111111111111111111111111111-2222222222222222-01",
        Some("vendor=sampled"),
    )
    .unwrap();
    let unsampled = TraceContext::from_w3c(
        "00-33333333333333333333333333333333-4444444444444444-00",
        Some("vendor=unsampled"),
    )
    .unwrap();
    async {
        let detached = async {
            for _ in 0..3 {
                {
                    let _ambient = sampled.to_otel().attach();
                    assert_neutral(&sampled);
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::join!(
            assert_propagating(&sampled, false, &sampled),
            assert_propagating(&unsampled, true, &sampled),
            detached,
        );
        assert_neutral(&sampled);
        let request = Operation::request(Some(sampled.clone()), true);
        assert!(!request.is_recording());
        assert_eq!(request.carrier(), Some(&sampled));
        assert_eq!(spans.0.load(Ordering::Relaxed), 0);

        request.in_scope(|| {
            let operation = Operation::new("read", "internal", TraceParent::Explicit(&sampled));
            assert!(operation.is_recording());
            assert!(!operation.diagnostic());
            let carrier = operation.carrier().unwrap();
            assert_eq!(&carrier.traceparent()[3..35], &sampled.traceparent()[3..35]);
            assert_ne!(
                &carrier.traceparent()[36..52],
                &sampled.traceparent()[36..52]
            );
            operation.in_scope(|| {
                let omitted = Operation::new("over-budget", "internal", TraceParent::Inherit);
                assert!(!omitted.is_recording());
                assert_eq!(omitted.carrier(), Some(carrier));
                omitted.in_scope(|| {
                    let grandchild = Operation::new("grandchild", "internal", TraceParent::Inherit);
                    assert!(!grandchild.is_recording());
                    assert_eq!(grandchild.carrier(), Some(carrier));
                });
            });
            operation.outcome("success");
            assert_eq!(spans.0.load(Ordering::Relaxed), 1);

            for _ in 0..3 {
                let sibling = Operation::new("sibling", "internal", TraceParent::Inherit);
                assert!(!sibling.is_recording());
                assert_eq!(sibling.carrier(), Some(&sampled));
            }
        });
        assert_eq!(spans.0.load(Ordering::Relaxed), 1);
        assert_neutral(&sampled);
    }
    .with_subscriber(dispatch)
    .await;
}
