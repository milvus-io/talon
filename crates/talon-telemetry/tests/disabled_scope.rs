use talon_telemetry::{
    configure, current_carrier, enabled, v2_enabled, Config, Mode, Operation, TraceContext,
    TraceParent,
};

#[test]
fn request_scoped_configuration_requires_recording() {
    let result = Config {
        mode: Mode::RequestScoped,
        ..Config::default()
    }
    .validate();
    assert_eq!(result.is_ok(), cfg!(feature = "recording"));
}

#[tokio::test]
async fn disabled_scope_restores_outer_scope_and_survives_task_handoff() {
    configure(Config {
        mode: Mode::Propagate,
        v2_endpoints: vec!["*".into()],
        ..Config::default()
    })
    .unwrap();
    let parent = TraceContext::from_w3c(
        "00-11111111111111111111111111111111-2222222222222222-01",
        Some("vendor=value"),
    )
    .unwrap();
    let outer = Operation::new("outer", "internal", TraceParent::Explicit(&parent));
    let disabled = Operation::disabled();
    let child = outer
        .scope(async {
            let suppressed = disabled.scope(async {
                for _ in 0..3 {
                    assert!(!enabled());
                    assert!(!v2_enabled("peer"));
                    assert!(current_carrier().is_none());
                    for source in [
                        TraceParent::Inherit,
                        TraceParent::Explicit(&parent),
                        TraceParent::Root,
                    ] {
                        let child = Operation::new("child", "internal", source);
                        assert!(child.carrier().is_none());
                        assert!(!child.is_recording());
                    }
                    tokio::task::yield_now().await;
                }
            });
            let sibling = async {
                for _ in 0..3 {
                    assert!(v2_enabled("peer"));
                    assert_eq!(current_carrier().as_ref(), Some(&parent));
                    tokio::task::yield_now().await;
                }
            };
            tokio::join!(suppressed, sibling);
            let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                disabled.in_scope(|| panic!("test unwind"));
            }));
            assert!(unwind.is_err());
            assert_eq!(current_carrier().as_ref(), Some(&parent));
            disabled.in_scope(|| Operation::new("detached", "internal", TraceParent::Inherit))
        })
        .await;

    tokio::spawn(async move {
        outer
            .scope(async {
                child
                    .scope(async {
                        assert!(!enabled());
                        assert!(!v2_enabled("peer"));
                        assert!(current_carrier().is_none());
                    })
                    .await;
                assert!(enabled());
                assert_eq!(current_carrier().as_ref(), Some(&parent));
            })
            .await;
    })
    .await
    .unwrap();
    assert!(enabled());
    assert!(current_carrier().is_none());
}
