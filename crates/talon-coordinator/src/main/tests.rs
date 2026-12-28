use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicUsize, Ordering};

use talon_coordinator::MemoryStateStore;
use talon_core::{NodeHealth, NodeId, NodeMetricsSnapshot, NodeStatus, NODE_STATUS_SCHEMA_VERSION};
use talon_transport::frame::HEADER_LEN;

use super::control::read_control;
use super::proxy::{
    append_proxy_attempt_error, proxy_attempt_budget, proxy_request_budget,
    MAX_PROXY_ATTEMPT_ERRORS_BYTES,
};
use super::revisions::{revision_targets, validate_revision_ack};
use super::*;

pub(super) fn worker_identity(id: &str) -> WorkloadIdentity {
    WorkloadIdentity::new("cluster.example", "cluster-a", WorkloadRole::Worker, id).unwrap()
}

fn revision_policy() -> ObjectNamespacePolicy {
    ObjectNamespacePolicy::from_toml(
        "version = 1\n\
             [[workers]]\n\
             node_id = \"worker-1\"\n\
             control_address = \"worker-1:7002\"\n\
             grants = [\"s3/data/models\"]\n\
             [[workers]]\n\
             node_id = \"worker-no-address\"\n\
             grants = [\"s3/data/models\"]\n",
    )
    .unwrap()
}

fn revision_ack(
    cluster_id: &str,
    namespace: &str,
    revision: u64,
    worker_id: &str,
    incarnation: &str,
) -> ControlMessage {
    ControlMessage::MappingRevisionAck {
        cluster_id: cluster_id.into(),
        namespace: namespace.into(),
        revision,
        worker_id: worker_id.into(),
        worker_incarnation: incarnation.into(),
    }
}

#[test]
fn revision_ack_must_match_membership_and_requested_fence() {
    let worker = worker_status(
        "cluster-a",
        "worker-1",
        "worker-incarnation-1",
        "127.0.0.1:7001",
    );
    let namespace = "s3/data/models".parse().unwrap();
    let requested = MappingRevision::new(7);
    let valid = || {
        revision_ack(
            "cluster-a",
            "s3/data/models",
            7,
            "worker-1",
            "worker-incarnation-1",
        )
    };

    assert_eq!(
        validate_revision_ack(
            valid(),
            &worker_identity("worker-1"),
            &worker,
            "cluster-a",
            &namespace,
            requested,
        )
        .unwrap(),
        requested
    );
    assert!(validate_revision_ack(
        revision_ack(
            "cluster-a",
            "s3/data/models",
            7,
            "worker-1",
            "stale-incarnation",
        ),
        &worker_identity("worker-1"),
        &worker,
        "cluster-a",
        &namespace,
        requested,
    )
    .is_err());
    assert!(validate_revision_ack(
        revision_ack(
            "cluster-a",
            "s3/other",
            7,
            "worker-1",
            "worker-incarnation-1",
        ),
        &worker_identity("worker-1"),
        &worker,
        "cluster-a",
        &namespace,
        requested,
    )
    .is_err());
    assert!(validate_revision_ack(
        valid(),
        &worker_identity("worker-2"),
        &worker,
        "cluster-a",
        &namespace,
        requested,
    )
    .is_err());
    assert!(validate_revision_ack(
        revision_ack(
            "cluster-a",
            "s3/data/models",
            6,
            "worker-1",
            "worker-incarnation-1",
        ),
        &worker_identity("worker-1"),
        &worker,
        "cluster-a",
        &namespace,
        requested,
    )
    .is_err());
}

#[test]
fn revision_targets_require_healthy_ready_workers_and_control_addresses() {
    let mut unhealthy = worker_status(
        "cluster-a",
        "worker-1",
        "unhealthy-incarnation",
        "127.0.0.1:7001",
    );
    unhealthy.health = NodeHealth::Unhealthy;
    let mut unready = worker_status(
        "cluster-a",
        "worker-1",
        "unready-incarnation",
        "127.0.0.1:7001",
    );
    unready.ready = false;
    let no_address = worker_status(
        "cluster-a",
        "worker-no-address",
        "no-address-incarnation",
        "127.0.0.1:7001",
    );
    let unknown = worker_status(
        "cluster-a",
        "worker-unknown",
        "unknown-incarnation",
        "127.0.0.1:7001",
    );
    let healthy = worker_status(
        "cluster-a",
        "worker-1",
        "healthy-incarnation",
        "127.0.0.1:7001",
    );
    let snapshot = talon_coordinator::ClusterSnapshot {
        nodes: vec![unhealthy, unready, no_address, unknown, healthy],
        revision: talon_coordinator::StoreRevision::new("1").unwrap(),
        observed_at_unix_ms: 1,
    };

    let targets = revision_targets(&snapshot.nodes, &revision_policy());
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].worker.incarnation_id, "healthy-incarnation");
    assert_eq!(targets[0].address, "worker-1:7002");
    assert_eq!(targets[0].namespace.to_string(), "s3/data/models");
}

#[test]
fn dedicated_listener_routes_worker_service_messages_only() {
    let worker = ControlAccess::WorkerService(worker_identity("worker-1"));
    assert!(ControlAccess::Legacy.allows(true));
    assert!(ControlAccess::Legacy.allows(false));
    assert!(worker.allows(true));
    assert!(worker.allows_message(&ControlMessage::MembershipQuery {}));
    assert!(ControlAccess::PublicOnly.allows_message(&ControlMessage::MembershipQuery {}));
    assert!(!worker.allows(false));
    assert!(!ControlAccess::PublicOnly.allows(true));
    assert!(ControlAccess::PublicOnly.allows(false));
}

#[test]
fn authenticated_worker_fields_must_match_the_certificate_identity() {
    let access = ControlAccess::WorkerService(worker_identity("worker-1"));
    let mut status = worker_status("cluster-a", "worker-1", "inc-1", "127.0.0.1:7001");
    assert!(access
        .authorize(&ControlMessage::NodeStatusHeartbeat {
            status: Box::new(status.clone()),
        })
        .is_ok());
    status.cluster_id = "cluster-b".into();
    assert!(access
        .authorize(&ControlMessage::NodeStatusHeartbeat {
            status: Box::new(status.clone()),
        })
        .is_err());
    status.cluster_id = "cluster-a".into();
    status.node.role = NodeRole::Coordinator;
    assert!(access
        .authorize(&ControlMessage::NodeStatusHeartbeat {
            status: Box::new(status),
        })
        .is_err());
}

#[tokio::test]
async fn secure_listener_binds_status_incarnation_before_dispatch() {
    let store = Arc::new(MemoryStateStore::new());
    let observability = observability_over(
        Arc::clone(&store) as Arc<dyn ClusterStateStore>,
        "coordinator-1",
    );
    observability.check_ready().await.unwrap();
    let coordinator = test_coordinator(Arc::clone(&observability));
    let (mut client, server) = tokio::io::duplex(64 * 1024);
    let connection = tokio::spawn(handle_conn(
        server,
        coordinator,
        ControlAccess::WorkerService(worker_identity("worker-1")),
        Ipv4Addr::LOCALHOST.into(),
    ));

    let spoofed = ControlMessage::NodeStatusHeartbeat {
        status: Box::new(worker_status(
            "cluster-a",
            "worker-2",
            "spoofed-incarnation",
            "127.0.0.1:7002",
        )),
    };
    client
        .write_all(&codec::encode(0, &spoofed).unwrap())
        .await
        .unwrap();
    let (_, _, reply, _) = read_control(&mut client).await.unwrap().unwrap();
    assert!(matches!(reply, ControlMessage::Ack { ok: false, .. }));
    assert!(store.snapshot("cluster-a").await.unwrap().nodes.is_empty());

    let bound = ControlMessage::NodeStatusHeartbeat {
        status: Box::new(worker_status(
            "cluster-a",
            "worker-1",
            "bound-incarnation",
            "127.0.0.1:7001",
        )),
    };
    client
        .write_all(&codec::encode(0, &bound).unwrap())
        .await
        .unwrap();
    let (_, _, reply, _) = read_control(&mut client).await.unwrap().unwrap();
    assert!(matches!(
        reply,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: true,
            ..
        }
    ));
    let snapshot = store.snapshot("cluster-a").await.unwrap();
    assert_eq!(snapshot.nodes.len(), 1);
    assert_eq!(snapshot.nodes[0].node.id, NodeId::new("worker-1"));
    assert_eq!(snapshot.nodes[0].incarnation_id, "bound-incarnation");

    drop(client);
    connection.await.unwrap().unwrap();
}

#[tokio::test]
async fn status_heartbeat_updates_store_and_worker_membership() {
    let store: Arc<dyn ClusterStateStore> = Arc::new(MemoryStateStore::new());
    let observability = Arc::new(
        CoordinatorObservability::new(
            "cluster-a".into(),
            NodeInfo {
                id: NodeId::new("coordinator-1"),
                address: "127.0.0.1:7000".into(),
                role: NodeRole::Coordinator,
            },
            "127.0.0.1:8000".into(),
            Duration::from_secs(1),
            store,
        )
        .unwrap(),
    );
    observability.check_ready().await.unwrap();
    let coordinator = test_coordinator(Arc::clone(&observability));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let status = NodeStatus {
        schema_version: NODE_STATUS_SCHEMA_VERSION,
        cluster_id: "cluster-a".into(),
        node: NodeInfo {
            id: NodeId::new("worker-1"),
            address: "127.0.0.1:7001".into(),
            role: NodeRole::Worker,
        },
        incarnation_id: "worker-incarnation".into(),
        admin_address: Some("127.0.0.1:8001".into()),
        build_version: "test".into(),
        started_at_unix_ms: now,
        reported_at_unix_ms: now,
        heartbeat_seq: 0,
        health: NodeHealth::Healthy,
        ready: true,
        metrics: NodeMetricsSnapshot::default(),
        labels: BTreeMap::new(),
    };

    let reply = coordinator
        .dispatch(ControlMessage::NodeStatusHeartbeat {
            status: Box::new(status),
        })
        .await;
    assert!(matches!(
        reply,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: true,
            ..
        }
    ));
    assert_eq!(coordinator.service.membership().snapshot().len(), 1);
    assert_eq!(
        observability
            .store()
            .snapshot("cluster-a")
            .await
            .unwrap()
            .nodes
            .len(),
        1
    );
}

fn worker_status(cluster: &str, id: &str, incarnation: &str, addr: &str) -> NodeStatus {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    NodeStatus {
        schema_version: NODE_STATUS_SCHEMA_VERSION,
        cluster_id: cluster.into(),
        node: NodeInfo {
            id: NodeId::new(id),
            address: addr.into(),
            role: NodeRole::Worker,
        },
        incarnation_id: incarnation.into(),
        admin_address: Some("127.0.0.1:9001".into()),
        build_version: "test".into(),
        started_at_unix_ms: now,
        reported_at_unix_ms: now,
        heartbeat_seq: 0,
        health: NodeHealth::Healthy,
        ready: true,
        metrics: NodeMetricsSnapshot::default(),
        labels: BTreeMap::new(),
    }
}

#[tokio::test]
async fn stale_status_heartbeat_is_rejected_in_the_ack() {
    let store: Arc<dyn ClusterStateStore> = Arc::new(MemoryStateStore::new());
    let observability = observability_over(Arc::clone(&store), "coordinator-1");
    observability.check_ready().await.unwrap();
    let coordinator = test_coordinator(observability);

    let mut newer = worker_status(
        "cluster-a",
        "worker-1",
        "worker-incarnation",
        "127.0.0.1:7001",
    );
    newer.heartbeat_seq = 2;
    let accepted = coordinator
        .dispatch(ControlMessage::NodeStatusHeartbeat {
            status: Box::new(newer),
        })
        .await;
    assert!(matches!(
        accepted,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: true,
            ..
        }
    ));

    let mut stale = worker_status(
        "cluster-a",
        "worker-1",
        "worker-incarnation",
        "127.0.0.1:7001",
    );
    stale.heartbeat_seq = 1;
    let rejected = coordinator
        .dispatch(ControlMessage::NodeStatusHeartbeat {
            status: Box::new(stale),
        })
        .await;
    assert!(matches!(
        rejected,
        ControlMessage::NodeStatusAck {
            accepted: false,
            serving: false,
            detail: Some(_)
        }
    ));
}

pub(super) fn observability_over(
    store: Arc<dyn ClusterStateStore>,
    node_id: &str,
) -> Arc<CoordinatorObservability> {
    observability_over_with_grace(store, node_id, Duration::ZERO)
}

fn observability_over_with_grace(
    store: Arc<dyn ClusterStateStore>,
    node_id: &str,
    grace: Duration,
) -> Arc<CoordinatorObservability> {
    Arc::new(
        CoordinatorObservability::new(
            "cluster-a".into(),
            NodeInfo {
                id: NodeId::new(node_id),
                address: format!("127.0.0.1:70{}", node_id.len()),
                role: NodeRole::Coordinator,
            },
            "127.0.0.1:8000".into(),
            Duration::from_secs(1),
            store,
        )
        .unwrap()
        .with_state_failure_grace(grace),
    )
}

fn test_coordinator(observability: Arc<CoordinatorObservability>) -> Arc<Coordinator> {
    Coordinator::new(
        observability,
        Duration::from_secs(30),
        ZoneAffinity::default(),
    )
}

fn proxy_test_coordinator() -> Arc<Coordinator> {
    let store: Arc<dyn ClusterStateStore> = Arc::new(MemoryStateStore::new());
    test_coordinator(observability_over(store, "proxy-test"))
}

fn proxy_worker(address: String) -> NodeInfo {
    NodeInfo {
        id: NodeId::new("proxy-worker"),
        address,
        role: NodeRole::Worker,
    }
}

fn stat_request() -> ControlMessage {
    ControlMessage::StatObject {
        object: talon_core::ObjectId::new(talon_core::Backend::S3, "bucket", "object"),
    }
}

fn stat_reply() -> ControlMessage {
    ControlMessage::ObjectStat {
        size: 42,
        version: "version-1".into(),
    }
}

fn worker_control_reply(header: &FrameHeader, schema: u16, reply: ControlMessage) -> Vec<u8> {
    assert_eq!(schema, 6);
    talon_transport::envelope::response_version(
        codec::encode_reply_for_schema(header.request_id, reply, schema).unwrap(),
        header.version,
    )
}

#[tokio::test]
async fn proxy_capacity_wait_respects_the_request_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator = Coordinator::with_proxy_limits(
        observability_over(Arc::new(MemoryStateStore::new()), "waiting-proxy"),
        Duration::from_secs(30),
        1,
        1,
        WORKER_PROXY_IDLE_TTL,
        ZoneAffinity::default(),
    );
    let held = coordinator.worker_proxy_slots.acquire().await.unwrap();
    let workers = [proxy_worker(listener.local_addr().unwrap().to_string())];
    let result = coordinator
        .proxy_to_workers_with_budget(&workers, stat_request(), Duration::from_millis(20))
        .await;
    assert!(matches!(
        result,
        ControlMessage::ControlFailure {
            code: talon_transport::DataErrorCode::Timeout,
            ..
        }
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
    drop(held);
    assert_eq!(coordinator.worker_proxy_slots.available_permits(), 1);
}

#[tokio::test]
async fn proxy_keeps_request_namespace_on_reused_worker_connections() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        for namespace in ["a", "b", "default"] {
            let (header, schema, _, metadata) = read_control(&mut stream).await.unwrap().unwrap();
            assert_eq!(
                metadata.namespace.unwrap_or_default().effective_name(),
                namespace
            );
            stream
                .write_all(&worker_control_reply(&header, schema, stat_reply()))
                .await
                .unwrap();
            stream.flush().await.unwrap();
        }
    });
    let coordinator = proxy_test_coordinator();
    let workers = vec![proxy_worker(address)];
    for namespace in ["a", "b", "default"] {
        let reply = REQUEST_NAMESPACE
            .scope(
                talon_core::NamespaceId::named(namespace),
                coordinator.proxy_to_workers(&workers, stat_request()),
            )
            .await;
        assert_eq!(reply, stat_reply());
    }
    server.await.unwrap();
}

#[tokio::test]
async fn credential_proxy_preserves_context_and_clears_it_between_requests() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move {
        for expected in [Some("A"), Some("B"), None] {
            // Close after each reply: subsequent proxy attempts must retry
            // a stale pooled socket with the same required credentials.
            let (mut stream, _) = listener.accept().await.unwrap();
            let (header, schema, request, metadata) =
                read_control(&mut stream).await.unwrap().unwrap();
            assert_eq!(header.version, if expected.is_some() { 4 } else { 1 });
            assert_eq!(
                metadata
                    .credential_broker
                    .as_ref()
                    .and_then(|broker| broker.config().request["scope"].as_str()),
                expected
            );
            let reply = match request {
                ControlMessage::StatObject { .. } => stat_reply(),
                ControlMessage::ListObjects { .. } => {
                    ControlMessage::ObjectList { entries: vec![] }
                }
                other => panic!("unexpected request: {other:?}"),
            };
            stream
                .write_all(&worker_control_reply(&header, schema, reply))
                .await
                .unwrap();
        }
    });
    let state = proxy_test_coordinator();
    state.observability.check_ready().await.unwrap();
    assert!(matches!(
        state
            .dispatch(ControlMessage::NodeStatusHeartbeat {
                status: Box::new(worker_status("cluster-a", "worker-1", "inc-1", &address))
            })
            .await,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: true,
            ..
        }
    ));
    let (mut client, stream) = tokio::io::duplex(4096);
    let connection = tokio::spawn(handle_conn(
        stream,
        state,
        ControlAccess::Legacy,
        Ipv4Addr::LOCALHOST.into(),
    ));
    for scope in [Some("A"), Some("B"), None] {
        let message = if scope == Some("B") {
            ControlMessage::ListObjects {
                prefix: "s3/bucket".into(),
            }
        } else {
            stat_request()
        };
        let mut frame = codec::encode(7, &message).unwrap();
        if let Some(scope) = scope {
            talon_transport::envelope::encode_credential_broker(
                &mut frame,
                &talon_core::BrokerConfig {
                    origin: Some(talon_core::OriginOptions {
                        endpoint: Some("storage.example".into()),
                        region: Some("us-west-2".into()),
                        ..Default::default()
                    }),
                    url: "http://broker/v1/credentials/assume-role".into(),
                    request: serde_json::json!({"csp":"aws", "scope":scope}),
                },
            )
            .unwrap();
        }
        client.write_all(&frame).await.unwrap();
        let (header, payload) = talon_transport::read_frame(&mut client, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(header.version, if scope.is_some() { 4 } else { 1 });
        let mut frame = header.encode().to_vec();
        frame.extend_from_slice(&payload);
        let reply = codec::decode(&frame).unwrap().1;
        if scope == Some("B") {
            assert!(matches!(reply, ControlMessage::ObjectList { .. }));
        } else {
            assert_eq!(reply, stat_reply());
        }
    }
    drop(client);
    connection.await.unwrap().unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn proxy_reuses_one_worker_connection_for_sequential_stats() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let accepts = Arc::new(AtomicUsize::new(0));
    let server_accepts = Arc::clone(&accepts);
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            server_accepts.fetch_add(1, Ordering::SeqCst);
            let _connection = tokio::spawn(async move {
                while let Some((header, schema, request, _)) =
                    read_control(&mut stream).await.unwrap()
                {
                    assert!(matches!(request, ControlMessage::StatObject { .. }));
                    stream
                        .write_all(&worker_control_reply(&header, schema, stat_reply()))
                        .await
                        .unwrap();
                    stream.flush().await.unwrap();
                }
            });
        }
    });
    let workers = vec![proxy_worker(address.clone())];
    let coordinator = proxy_test_coordinator();

    for _ in 0..100 {
        assert_eq!(
            coordinator.proxy_to_workers(&workers, stat_request()).await,
            stat_reply()
        );
    }

    assert_eq!(accepts.load(Ordering::SeqCst), 1);
    assert_eq!(coordinator.worker_proxy_pool.idle_count(&address), 1);
    server.abort();
}

#[tokio::test]
async fn proxy_retries_a_peer_closed_idle_connection_once() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let accepts = Arc::new(AtomicUsize::new(0));
    let server_accepts = Arc::clone(&accepts);
    let (first_closed_tx, first_closed_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut first_closed_tx = Some(first_closed_tx);
        for accepted in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            server_accepts.fetch_add(1, Ordering::SeqCst);
            let (header, schema, request, _) = read_control(&mut stream).await.unwrap().unwrap();
            assert_eq!(schema, codec::MIN_CONTROL_SCHEMA_VERSION);
            assert!(matches!(request, ControlMessage::StatObject { .. }));
            stream
                .write_all(&worker_control_reply(&header, schema, stat_reply()))
                .await
                .unwrap();
            stream.flush().await.unwrap();
            drop(stream);
            if accepted == 0 {
                first_closed_tx.take().unwrap().send(()).unwrap();
            }
        }
    });
    let workers = vec![proxy_worker(address.clone())];
    let coordinator = proxy_test_coordinator();

    assert_eq!(
        coordinator.proxy_to_workers(&workers, stat_request()).await,
        stat_reply()
    );
    first_closed_rx.await.unwrap();
    assert_eq!(
        coordinator.proxy_to_workers(&workers, stat_request()).await,
        stat_reply()
    );

    server.await.unwrap();
    assert_eq!(accepts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn proxy_concurrency_limit_applies_backpressure_before_connecting() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let accepts = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Semaphore::new(0));
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let server_accepts = Arc::clone(&accepts);
    let server_active = Arc::clone(&active);
    let server_max_active = Arc::clone(&max_active);
    let server_release = Arc::clone(&release);
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            server_accepts.fetch_add(1, Ordering::SeqCst);
            let active = Arc::clone(&server_active);
            let max_active = Arc::clone(&server_max_active);
            let release = Arc::clone(&server_release);
            let started_tx = started_tx.clone();
            let _connection = tokio::spawn(async move {
                while let Some((header, schema, request, _)) =
                    read_control(&mut stream).await.unwrap()
                {
                    assert!(matches!(request, ControlMessage::StatObject { .. }));
                    let now_active = active.fetch_add(1, Ordering::SeqCst) + 1;
                    max_active.fetch_max(now_active, Ordering::SeqCst);
                    started_tx.send(()).unwrap();
                    let permit = Arc::clone(&release).acquire_owned().await.unwrap();
                    permit.forget();
                    stream
                        .write_all(&worker_control_reply(&header, schema, stat_reply()))
                        .await
                        .unwrap();
                    stream.flush().await.unwrap();
                    active.fetch_sub(1, Ordering::SeqCst);
                }
            });
        }
    });

    let coordinator = Coordinator::with_proxy_limits(
        observability_over(Arc::new(MemoryStateStore::new()), "bounded-proxy"),
        Duration::from_secs(30),
        2,
        2,
        WORKER_PROXY_IDLE_TTL,
        ZoneAffinity::default(),
    );
    let workers = vec![proxy_worker(address)];
    let mut requests = Vec::new();
    for _ in 0..4 {
        let coordinator = Arc::clone(&coordinator);
        let workers = workers.clone();
        requests.push(tokio::spawn(async move {
            coordinator.proxy_to_workers(&workers, stat_request()).await
        }));
    }

    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(1), started_rx.recv())
            .await
            .expect("two requests did not reach the worker")
            .expect("worker start channel closed");
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), started_rx.recv())
            .await
            .is_err(),
        "a third request reached the worker before a proxy slot was released"
    );

    release.add_permits(4);
    for request in requests {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), request)
                .await
                .expect("bounded proxy request stalled")
                .unwrap(),
            stat_reply()
        );
    }
    assert_eq!(max_active.load(Ordering::SeqCst), 2);
    assert_eq!(accepts.load(Ordering::SeqCst), 2);
    server.abort();
}

#[test]
fn listings_use_one_dedicated_total_proxy_budget() {
    let listing = ControlMessage::ListObjects {
        prefix: "s3/bucket".into(),
    };
    let stat = ControlMessage::StatObject {
        object: talon_core::ObjectId::new(talon_core::Backend::S3, "bucket", "object"),
    };

    assert_eq!(proxy_request_budget(&listing), Duration::from_secs(25));
    assert_eq!(proxy_request_budget(&stat), Duration::from_secs(5));
    assert!(proxy_request_budget(&listing) > proxy_request_budget(&stat));
    assert!(
        proxy_request_budget(&listing) < Duration::from_secs(30),
        "listing proxy must leave headroom inside the FUSE client deadline"
    );
    assert_eq!(
        proxy_attempt_budget(proxy_request_budget(&listing), 2),
        Duration::from_secs(24),
        "listing keeps most of its long-running budget while reserving a retry"
    );
    assert_eq!(
        proxy_attempt_budget(proxy_request_budget(&listing), 1),
        Duration::from_secs(25),
        "a sole listing worker keeps the full long-running budget"
    );
    assert_eq!(
        proxy_attempt_budget(Duration::from_millis(2_100), 3),
        Duration::from_millis(700),
        "a tight budget degrades to an even split"
    );
    assert_eq!(
        proxy_attempt_budget(Duration::from_millis(3_001), 3),
        Duration::from_millis(1_001),
        "crossing the one-second reserve threshold must be continuous"
    );
}

#[tokio::test(start_paused = true)]
async fn credential_metadata_proxy_reserves_retries_and_allows_cold_acquisition() {
    talon_transport::RequestContext::from_properties(&[(
        "credential_broker",
        r#"{"url":"http://broker","request":{"csp":"aws"},"origin":{"endpoint":"storage.example","region":"us-west-2"}}"#,
    )])
    .unwrap()
    .scope(async {
        for (request, expected_budget, crowded_attempt) in [
            (
                stat_request(),
                Duration::from_millis(17_700),
                Duration::from_millis(177),
            ),
            (
                ControlMessage::ListObjects {
                    prefix: "s3/bucket".into(),
                },
                Duration::from_millis(37_700),
                Duration::from_millis(377),
            ),
        ] {
            let total = proxy_request_budget(&request);
            assert_eq!(total, expected_budget);
            assert_eq!(proxy_attempt_budget(total, 1), total);
            assert_eq!(proxy_attempt_budget(total, 100), crowded_attempt);
            let attempt = proxy_attempt_budget(total, 2);
            assert_eq!(total - attempt, Duration::from_secs(1));
            let reply = tokio::time::timeout(attempt, async {
                tokio::time::sleep(Duration::from_secs(13)).await;
                stat_reply()
            })
            .await
            .expect("cold credential acquisition must fit the proxy attempt");
            assert_eq!(reply, stat_reply());
        }
    })
    .await;
    assert_eq!(
        proxy_request_budget(&stat_request()),
        Duration::from_secs(5)
    );
}

#[test]
fn proxy_attempt_errors_are_bounded_without_hiding_the_next_worker() {
    let mut errors = String::new();
    let oversized = format!(
        "worker-a: actionable listing limit; narrow the namespace prefix: {}",
        "x".repeat(MAX_PROXY_ATTEMPT_ERRORS_BYTES)
    );

    append_proxy_attempt_error(&mut errors, &oversized);
    append_proxy_attempt_error(&mut errors, "worker-b: backend mismatch");

    assert!(errors.len() <= MAX_PROXY_ATTEMPT_ERRORS_BYTES);
    assert!(errors.contains("worker-a: actionable listing limit"));
    assert!(errors.contains("worker-b: backend mismatch"));
}

#[tokio::test]
async fn proxy_retries_after_a_worker_rejects_the_request() {
    let rejecting_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rejecting_address = rejecting_listener.local_addr().unwrap().to_string();
    let rejecting_server = tokio::spawn(async move {
        let (mut stream, _) = rejecting_listener.accept().await.unwrap();
        let (header, schema, request, _) = read_control(&mut stream).await.unwrap().unwrap();
        assert!(matches!(request, ControlMessage::ListObjects { .. }));
        let reply = worker_control_reply(
            &header,
            schema,
            ControlMessage::Ack {
                ok: false,
                detail: Some("worker backend mismatch".into()),
            },
        );
        stream.write_all(&reply).await.unwrap();
        stream.flush().await.unwrap();
    });

    let serving_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let serving_address = serving_listener.local_addr().unwrap().to_string();
    let serving_server = tokio::spawn(async move {
        let (mut stream, _) = serving_listener.accept().await.unwrap();
        let (header, schema, request, _) = read_control(&mut stream).await.unwrap().unwrap();
        assert!(matches!(request, ControlMessage::ListObjects { .. }));
        let reply = worker_control_reply(
            &header,
            schema,
            ControlMessage::ObjectList {
                entries: vec![talon_transport::ObjectEntry {
                    path: "s3/bucket/object".into(),
                    size: 42,
                }],
            },
        );
        stream.write_all(&reply).await.unwrap();
        stream.flush().await.unwrap();
    });

    let workers = vec![
        NodeInfo {
            id: NodeId::new("worker-rejects"),
            address: rejecting_address,
            role: NodeRole::Worker,
        },
        NodeInfo {
            id: NodeId::new("worker-serves"),
            address: serving_address,
            role: NodeRole::Worker,
        },
    ];
    let reply = proxy_test_coordinator()
        .proxy_to_workers(
            &workers,
            ControlMessage::ListObjects {
                prefix: "s3/bucket".into(),
            },
        )
        .await;

    assert!(matches!(
        reply,
        ControlMessage::ObjectList { entries }
            if entries == vec![talon_transport::ObjectEntry {
                path: "s3/bucket/object".into(),
                size: 42,
            }]
    ));
    rejecting_server.await.unwrap();
    serving_server.await.unwrap();
}

#[tokio::test]
async fn proxy_retries_a_healthy_worker_after_a_silent_worker_times_out() {
    check_proxy_timeout_failover(
        talon_transport::RequestContext::default(),
        ControlMessage::ListObjects {
            prefix: "s3/bucket".into(),
        },
        ControlMessage::ObjectList {
            entries: vec![talon_transport::ObjectEntry {
                path: "s3/bucket/object".into(),
                size: 42,
            }],
        },
    )
    .await;
}

#[tokio::test]
async fn credential_metadata_proxy_retries_after_a_silent_worker_times_out() {
    let context = talon_transport::RequestContext::from_properties(&[(
        "credential_broker",
        r#"{"url":"http://broker","request":{"csp":"aws"},"origin":{"endpoint":"storage.example","region":"us-west-2"}}"#,
    )])
    .unwrap();
    for (request, reply) in [
        (stat_request(), stat_reply()),
        (
            ControlMessage::ListObjects {
                prefix: "s3/bucket".into(),
            },
            ControlMessage::ObjectList { entries: vec![] },
        ),
    ] {
        check_proxy_timeout_failover(context.clone(), request, reply).await;
    }
}

async fn check_proxy_timeout_failover(
    context: talon_transport::RequestContext,
    message: ControlMessage,
    expected_reply: ControlMessage,
) {
    let stalled_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stalled_address = stalled_listener.local_addr().unwrap().to_string();
    let (stalled_request_tx, stalled_request_rx) = tokio::sync::oneshot::channel();
    let expected_request = message.clone();
    let expected_broker = context.credential_broker.clone();
    let stalled_server = tokio::spawn(async move {
        let (mut stream, _) = stalled_listener.accept().await.unwrap();
        let (_, _, request, metadata) = read_control(&mut stream).await.unwrap().unwrap();
        assert_eq!(request, expected_request);
        assert_eq!(
            metadata
                .credential_broker
                .as_ref()
                .map(|b| (&b.config().url, &b.config().request)),
            expected_broker
                .as_ref()
                .map(|b| (&b.config().url, &b.config().request))
        );
        stalled_request_tx.send(()).unwrap();
        std::future::pending::<()>().await;
    });

    let serving_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let serving_address = serving_listener.local_addr().unwrap().to_string();
    let expected_request = message.clone();
    let expected_broker = context.credential_broker.clone();
    let reply = expected_reply.clone();
    let serving_server = tokio::spawn(async move {
        let (mut stream, _) = serving_listener.accept().await.unwrap();
        let (header, schema, request, metadata) = read_control(&mut stream).await.unwrap().unwrap();
        assert_eq!(request, expected_request);
        assert_eq!(
            metadata
                .credential_broker
                .as_ref()
                .map(|b| (&b.config().url, &b.config().request)),
            expected_broker
                .as_ref()
                .map(|b| (&b.config().url, &b.config().request))
        );
        let reply = worker_control_reply(&header, schema, reply);
        stream.write_all(&reply).await.unwrap();
        stream.flush().await.unwrap();
    });

    let workers = vec![
        NodeInfo {
            id: NodeId::new("worker-stalls"),
            address: stalled_address,
            role: NodeRole::Worker,
        },
        NodeInfo {
            id: NodeId::new("worker-serves"),
            address: serving_address,
            role: NodeRole::Worker,
        },
    ];
    let budget = Duration::from_secs(4);
    let proxy = tokio::spawn(async move {
        context
            .scope(proxy_test_coordinator().proxy_to_workers_with_budget(&workers, message, budget))
            .await
    });

    tokio::time::timeout(Duration::from_secs(5), stalled_request_rx)
        .await
        .expect("coordinator did not reach the stalled worker")
        .expect("stalled worker exited before receiving the request");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::time::resume();

    let reply = tokio::time::timeout(Duration::from_secs(3), proxy)
        .await
        .expect("coordinator did not retry the healthy worker")
        .unwrap();
    assert_eq!(reply, expected_reply);

    stalled_server.abort();
    serving_server.await.unwrap();
}

#[tokio::test]
async fn proxy_attempt_timeouts_do_not_reset_the_shared_total_budget() {
    let first_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first_address = first_listener.local_addr().unwrap().to_string();
    let (first_request_tx, first_request_rx) = tokio::sync::oneshot::channel();
    let first_server = tokio::spawn(async move {
        let (mut stream, _) = first_listener.accept().await.unwrap();
        let (_, _, request, _) = read_control(&mut stream).await.unwrap().unwrap();
        assert!(matches!(request, ControlMessage::ListObjects { .. }));
        first_request_tx.send(()).unwrap();
        std::future::pending::<()>().await;
    });

    let second_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second_address = second_listener.local_addr().unwrap().to_string();
    let (second_request_tx, second_request_rx) = tokio::sync::oneshot::channel();
    let second_server = tokio::spawn(async move {
        let (mut stream, _) = second_listener.accept().await.unwrap();
        let (_, _, request, _) = read_control(&mut stream).await.unwrap().unwrap();
        assert!(matches!(request, ControlMessage::ListObjects { .. }));
        second_request_tx.send(()).unwrap();
        std::future::pending::<()>().await;
    });

    let workers = vec![
        NodeInfo {
            id: NodeId::new("worker-stalls-first"),
            address: first_address.clone(),
            role: NodeRole::Worker,
        },
        NodeInfo {
            id: NodeId::new("worker-stalls-second"),
            address: second_address.clone(),
            role: NodeRole::Worker,
        },
    ];
    let budget = Duration::from_secs(6);
    let started = tokio::time::Instant::now();
    let proxy = tokio::spawn(async move {
        proxy_test_coordinator()
            .proxy_to_workers_with_budget(
                &workers,
                ControlMessage::ListObjects {
                    prefix: "s3/bucket".into(),
                },
                budget,
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(5), first_request_rx)
        .await
        .expect("coordinator did not reach the first worker")
        .expect("first worker exited before receiving the request");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(1), second_request_rx)
        .await
        .expect("coordinator did not spend a separate slice on the second worker")
        .expect("second worker exited before receiving the request");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::resume();

    let reply = tokio::time::timeout(Duration::from_secs(1), proxy)
        .await
        .expect("second worker received a fresh total budget")
        .unwrap();
    assert!(
        started.elapsed() < budget + Duration::from_secs(2),
        "shared {budget:?} budget took {:?}",
        started.elapsed()
    );
    let detail = match reply {
        ControlMessage::ControlFailure {
            code: talon_transport::DataErrorCode::Timeout,
            message,
        } => message,
        other => panic!("expected aggregate proxy timeout, got {other:?}"),
    };
    assert!(detail.contains(&first_address), "{detail}");
    assert!(detail.contains(&second_address), "{detail}");

    first_server.abort();
    second_server.abort();
}

#[tokio::test]
async fn worker_registered_on_one_coordinator_is_visible_through_another() {
    // Two coordinators share one backend. A worker heartbeat lands on A; B
    // must observe it after reconciling from shared state, and both derive
    // the same deterministic placement version (#80/#81).
    let store: Arc<dyn ClusterStateStore> = Arc::new(MemoryStateStore::new());
    let obs_a = observability_over(Arc::clone(&store), "coord-a");
    let obs_b = observability_over(Arc::clone(&store), "coord-b");
    obs_a.check_ready().await.unwrap();
    obs_b.check_ready().await.unwrap();
    let coord_a = test_coordinator(Arc::clone(&obs_a));
    let coord_b = test_coordinator(Arc::clone(&obs_b));

    let reply = coord_a
        .dispatch(ControlMessage::NodeStatusHeartbeat {
            status: Box::new(worker_status(
                "cluster-a",
                "worker-1",
                "inc-1",
                "127.0.0.1:7001",
            )),
        })
        .await;
    assert!(matches!(
        reply,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: true,
            ..
        }
    ));

    // B has not seen the worker locally yet.
    assert_eq!(coord_b.service.membership().snapshot().len(), 0);
    // After B reconciles from the shared store, it sees the worker.
    obs_b
        .reconcile_membership(coord_b.service.membership())
        .await
        .unwrap();
    assert_eq!(coord_b.service.membership().snapshot().len(), 1);

    // Both coordinators now compute the identical placement version.
    obs_a
        .reconcile_membership(coord_a.service.membership())
        .await
        .unwrap();
    assert_eq!(
        coord_a.service.membership().epoch(),
        coord_b.service.membership().epoch()
    );
}

#[tokio::test]
async fn membership_queries_use_last_good_view_only_within_failure_grace() {
    let store = Arc::new(MemoryStateStore::new());
    let grace = Duration::from_millis(300);
    let obs = observability_over_with_grace(store.clone(), "coord-a", grace);
    let coordinator = test_coordinator(obs.clone());
    let status = worker_status("cluster-a", "w", "first", "127.0.0.1:7");
    assert!(matches!(
        coordinator
            .dispatch(ControlMessage::NodeStatusHeartbeat {
                status: Box::new(status),
            })
            .await,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: true,
            ..
        }
    ));
    store.set_available(false);
    assert!(obs
        .reconcile_membership(coordinator.service.membership())
        .await
        .is_err());
    assert!(obs.is_ready());
    assert!(
        matches!(coordinator.dispatch(ControlMessage::MembershipQuery {}).await,
        ControlMessage::MembershipList { view } if view.workers.len() == 1)
    );
    assert!(
        matches!(coordinator.dispatch(ControlMessage::PlacementLookup { block: sample_block(), k: 1 }).await,
        ControlMessage::PlacementResponse { owners, .. } if owners == vec![NodeId::new("w")])
    );
    tokio::time::sleep(grace + Duration::from_millis(50)).await;
    assert!(!obs.is_ready());
    for request in [
        ControlMessage::MembershipQuery {},
        ControlMessage::PlacementLookup {
            block: sample_block(),
            k: 1,
        },
    ] {
        assert!(matches!(
            coordinator.dispatch(request).await,
            ControlMessage::Ack { ok: false, .. }
                | ControlMessage::ControlFailure {
                    code: talon_transport::DataErrorCode::Unavailable,
                    ..
                }
        ));
    }
    store.set_available(true);
    obs.reconcile_membership(coordinator.service.membership())
        .await
        .unwrap();
    assert!(
        matches!(coordinator.dispatch(ControlMessage::MembershipQuery {}).await,
        ControlMessage::MembershipList { view } if view.workers.len() == 1)
    );
    obs.begin_shutdown();
    assert!(matches!(
        coordinator
            .dispatch(ControlMessage::MembershipQuery {})
            .await,
        ControlMessage::Ack { ok: false, .. }
            | ControlMessage::ControlFailure {
                code: talon_transport::DataErrorCode::Unavailable,
                ..
            }
    ));
}

#[tokio::test]
async fn reads_fail_closed_when_state_store_unavailable() {
    // With shared state unavailable the coordinator must not answer placement
    // or membership from stale local state (#73).
    let store = Arc::new(MemoryStateStore::new());
    let obs = observability_over(Arc::clone(&store) as Arc<dyn ClusterStateStore>, "coord-a");
    obs.check_ready().await.unwrap();
    let coord = test_coordinator(Arc::clone(&obs));
    // Seed a worker so a "leaky" implementation would have something to serve.
    coord
        .dispatch(ControlMessage::NodeStatusHeartbeat {
            status: Box::new(worker_status(
                "cluster-a",
                "worker-1",
                "inc-1",
                "127.0.0.1:7001",
            )),
        })
        .await;

    // Inject a store outage; the next reconcile clears readiness.
    store.set_available(false);
    let _ = obs.reconcile_membership(coord.service.membership()).await;
    assert!(!obs.is_ready());

    let placement = coord
        .dispatch(ControlMessage::PlacementLookup {
            block: sample_block(),
            k: 1,
        })
        .await;
    assert!(matches!(placement, ControlMessage::Ack { ok: false, .. }));
    let membership = coord.dispatch(ControlMessage::MembershipQuery {}).await;
    assert!(matches!(membership, ControlMessage::ControlFailure { .. }));

    // Recovery restores service.
    store.set_available(true);
    obs.reconcile_membership(coord.service.membership())
        .await
        .unwrap();
    assert!(obs.is_ready());
    let placement = coord
        .dispatch(ControlMessage::PlacementLookup {
            block: sample_block(),
            k: 1,
        })
        .await;
    assert!(matches!(
        placement,
        ControlMessage::PlacementResponse { .. }
    ));
}

#[tokio::test]
async fn graceful_shutdown_releases_lease_and_stops_serving() {
    let store: Arc<dyn ClusterStateStore> = Arc::new(MemoryStateStore::new());
    let obs = observability_over(Arc::clone(&store), "coord-a");
    obs.check_ready().await.unwrap();
    // The coordinator has registered its own lease via a heartbeat.
    obs.upsert_status(obs.status(), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(store.snapshot("cluster-a").await.unwrap().nodes.len(), 1);

    obs.begin_shutdown();
    assert!(!obs.is_ready(), "shutting-down coordinator is not ready");
    let removed = obs.remove_self().await.unwrap();
    assert_eq!(
        removed.disposition,
        talon_coordinator::WriteDisposition::Applied
    );
    assert_eq!(store.snapshot("cluster-a").await.unwrap().nodes.len(), 0);
}

#[tokio::test]
async fn retained_metadata_preserves_corrupt_protocol_and_discovery_outage() {
    let store = Arc::new(MemoryStateStore::new());
    let obs = observability_over(store.clone(), "coord-a");
    obs.check_ready().await.unwrap();
    let coord = test_coordinator(obs.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let fake = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let (header, payload) = talon_transport::read_frame(&mut stream, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(
            codec::request_schema(&header, &payload).unwrap(),
            codec::MIN_CONTROL_SCHEMA_VERSION,
        );
        stream.write_all(&[0u8; HEADER_LEN]).await.unwrap();
    });
    let reply = coord
        .proxy_to_workers(&[proxy_worker(address)], stat_request())
        .await;
    assert!(matches!(
        reply,
        ControlMessage::ControlFailure {
            code: talon_transport::DataErrorCode::Internal,
            ..
        }
    ));
    fake.await.unwrap();
    store.set_available(false);
    for request in [
        ControlMessage::MembershipQuery {},
        stat_request(),
        ControlMessage::ListObjects {
            prefix: "s3/b/p".into(),
        },
    ] {
        assert!(matches!(
            coord.dispatch(request).await,
            ControlMessage::ControlFailure {
                code: talon_transport::DataErrorCode::Unavailable,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn empty_metadata_returns_unavailable() {
    let coord = proxy_test_coordinator();
    coord.observability.check_ready().await.unwrap();
    let (mut client, stream) = tokio::io::duplex(4096);
    let connection = tokio::spawn(handle_conn(
        stream,
        coord.clone(),
        ControlAccess::Legacy,
        Ipv4Addr::LOCALHOST.into(),
    ));
    client
        .write_all(&codec::encode(1, &stat_request()).unwrap())
        .await
        .unwrap();
    let (_, _, reply, _) = read_control(&mut client).await.unwrap().unwrap();
    assert!(matches!(
        reply,
        ControlMessage::ControlFailure {
            code: talon_transport::DataErrorCode::Unavailable,
            ..
        }
    ));
    drop(client);
    connection.await.unwrap().unwrap();
    assert!(coord
        .observability
        .metrics()
        .render()
        .contains("talon_coordinator_control_errors_total{operation=\"other\"} 1"));
}

#[tokio::test]
async fn shutdown_waits_for_an_accepted_control_response() {
    use tokio::io::AsyncReadExt;
    let state = proxy_test_coordinator();
    state.observability.check_ready().await.unwrap();
    state
        .observability
        .reconcile_membership(state.service.membership())
        .await
        .unwrap();
    // Force the response to remain in flight until the client reads it.
    let (mut client, stream) = tokio::io::duplex(1);
    let serving = state.clone();
    let mut task = tokio::spawn(async move {
        handle_conn(
            stream,
            serving,
            ControlAccess::Legacy,
            Ipv4Addr::LOCALHOST.into(),
        )
        .await
    });
    client
        .write_all(&codec::encode(1, &ControlMessage::MembershipQuery {}).unwrap())
        .await
        .unwrap();
    let mut prefix = [0];
    client.read_exact(&mut prefix).await.unwrap();
    state.observability.begin_shutdown();
    assert!(tokio::time::timeout(Duration::from_millis(10), &mut task)
        .await
        .is_err());
    let mut response = prefix.as_slice().chain(client);
    let (_, _, message, _) =
        tokio::time::timeout(Duration::from_secs(1), read_control(&mut response))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    assert!(matches!(message, ControlMessage::MembershipList { .. }));
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(response.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn draining_closes_idle_control_connection_and_rejects_mutation() {
    let state = proxy_test_coordinator();
    state.observability.check_ready().await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let serving = state.clone();
    let task = tokio::spawn(async move {
        handle_conn(
            stream,
            serving,
            ControlAccess::Legacy,
            Ipv4Addr::LOCALHOST.into(),
        )
        .await
    });
    client
        .write_all(&codec::encode(1, &ControlMessage::MembershipQuery {}).unwrap())
        .await
        .unwrap();
    assert!(read_control(&mut client).await.unwrap().is_some());
    state.observability.begin_shutdown();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let status = worker_status("cluster-a", "late-worker", "late-instance", "127.0.0.1:7");
    assert!(matches!(
        state
            .dispatch(ControlMessage::NodeStatusHeartbeat {
                status: Box::new(status),
            })
            .await,
        ControlMessage::ControlFailure {
            code: talon_transport::DataErrorCode::Unavailable,
            ..
        }
    ));
    assert!(state
        .observability
        .worker_registry()
        .await
        .unwrap()
        .value
        .members
        .is_empty());
}

fn sample_block() -> talon_core::BlockId {
    talon_core::BlockId::new(
        talon_core::ObjectId::new(talon_core::Backend::S3, "b", "o/1"),
        0,
        256 << 20,
        talon_core::Version::new("v1"),
    )
}
#[tokio::test]
async fn instance_ack_publishes_local_membership_without_a_reconcile_tick() {
    let store = Arc::new(MemoryStateStore::new());
    let obs = observability_over(store, "coordinator-1");
    obs.check_ready().await.unwrap();
    let coordinator = test_coordinator(obs);
    let mut status = worker_status("cluster-a", "w", "first", "127.0.0.1:7");
    status
        .labels
        .insert(talon_core::NODE_ZONE_LABEL.into(), "zone-a".into());

    for (ready, health) in [(false, NodeHealth::Healthy), (true, NodeHealth::Unhealthy)] {
        status.ready = ready;
        status.health = health;
        assert!(matches!(
            coordinator
                .dispatch(ControlMessage::NodeStatusHeartbeat {
                    status: Box::new(status.clone()),
                })
                .await,
            ControlMessage::NodeStatusAck {
                accepted: true,
                serving: false,
                ..
            }
        ));
        assert!(coordinator.service.membership().snapshot().is_empty());
        assert!(coordinator
            .observability
            .worker_registry()
            .await
            .unwrap()
            .value
            .members
            .is_empty());
        assert!(matches!(
            coordinator.dispatch(ControlMessage::MembershipQuery {}).await,
            ControlMessage::MembershipList { view } if view.workers.is_empty()
        ));
        status.heartbeat_seq += 1;
    }
    status.ready = true;
    status.health = NodeHealth::Healthy;
    assert!(matches!(
        coordinator
            .dispatch(ControlMessage::NodeStatusHeartbeat {
                status: Box::new(status.clone()),
            })
            .await,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: true,
            ..
        }
    ));
    // No background reconciliation runs in this test. A successful
    // readiness acknowledgement must already make the worker routable.
    assert_eq!(
        coordinator.service.membership().snapshot_zoned(),
        vec![(status.node.clone(), Some("zone-a".into()))],
        "heartbeat acknowledged before publishing membership"
    );
    assert!(matches!(
        coordinator.dispatch(ControlMessage::MembershipQuery {}).await,
        ControlMessage::MembershipList { view } if view.workers.len() == 1 &&
            matches!(view.workers[0].state, talon_core::worker_membership::InstanceState::Serving { .. })
    ));

    status.heartbeat_seq += 1;
    status.ready = false;
    assert!(matches!(
        coordinator
            .dispatch(ControlMessage::NodeStatusHeartbeat {
                status: Box::new(status),
            })
            .await,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: false,
            ..
        }
    ));
    let members = coordinator.service.membership().snapshot();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].id, NodeId::new("w"));
    assert!(members[0].address.is_empty());
    assert!(matches!(
        coordinator.dispatch(ControlMessage::MembershipQuery {}).await,
        ControlMessage::MembershipList { view } if view.workers.len() == 1 &&
            view.workers[0].state == talon_core::worker_membership::InstanceState::Offline
    ));
}

#[tokio::test]
async fn discovery_reports_conflicting_instances_without_changing_owners() {
    use talon_core::worker_membership::InstanceState;
    let store = Arc::new(MemoryStateStore::new());
    let obs = observability_over(store.clone(), "coordinator-1");
    let coordinator = test_coordinator(obs.clone());
    let first = worker_status("cluster-a", "w", "first", "127.0.0.1:7");
    assert!(matches!(
        coordinator
            .dispatch(ControlMessage::NodeStatusHeartbeat {
                status: Box::new(first),
            })
            .await,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: true,
            ..
        }
    ));
    let initial = obs.worker_discovery().await.unwrap();
    let second = worker_status("cluster-a", "w", "second", "127.0.0.1:8");
    assert!(matches!(
        coordinator
            .dispatch(ControlMessage::NodeStatusHeartbeat {
                status: Box::new(second),
            })
            .await,
        ControlMessage::NodeStatusAck {
            accepted: true,
            serving: false,
            ..
        }
    ));
    let conflict = obs.worker_discovery().await.unwrap();
    assert_eq!(initial.topology_token, conflict.topology_token);
    assert!(matches!(conflict.workers[0].state, InstanceState::Conflict));
    assert!(matches!(
        coordinator
            .dispatch(ControlMessage::MembershipQuery {})
            .await,
        ControlMessage::MembershipList { view } if view.workers.len() == 1 && matches!(view.workers[0].state, talon_core::worker_membership::InstanceState::Conflict)
    ));
}
#[tokio::test]
async fn revision_targets_ignore_management_projection_conflicts_and_retirement() {
    use talon_coordinator::state_store::registry::{change, MemberChange};
    use talon_core::worker_membership::WorkerMember;
    let store = Arc::new(MemoryStateStore::new());
    let obs = observability_over(store.clone(), "coordinator-1");
    let first = worker_status("cluster-a", "worker-1", "first", "127.0.0.1:7");
    assert!(obs
        .report_instance(first.clone(), Duration::from_secs(30))
        .await
        .unwrap());
    // Removing the management projection must not affect authoritative
    // instance targets used for revision propagation.
    store
        .remove_node("cluster-a", &first.node.id, &first.incarnation_id)
        .await
        .unwrap();
    assert!(store.snapshot("cluster-a").await.unwrap().nodes.is_empty());
    let targets = revision_targets(&obs.serving_workers().await.unwrap(), &revision_policy());
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].worker.incarnation_id, "first");
    let mut second = worker_status("cluster-a", "worker-1", "second", "127.0.0.1:8");
    assert!(!obs
        .report_instance(second.clone(), Duration::from_secs(30))
        .await
        .unwrap());
    assert!(revision_targets(&obs.serving_workers().await.unwrap(), &revision_policy()).is_empty());
    // Withdrawing the second incarnation restores the sole serving target.
    second.heartbeat_seq += 1;
    second.ready = false;
    assert!(!obs
        .report_instance(second, Duration::from_secs(30))
        .await
        .unwrap());
    assert_eq!(
        revision_targets(&obs.serving_workers().await.unwrap(), &revision_policy()).len(),
        1
    );
    // A stale live record must not revive a retired member for privileged updates.
    change(
        store.as_ref(),
        "cluster-a",
        MemberChange::SetMember(WorkerMember {
            worker_id: "worker-1".into(),
            zone: None,
            retired: true,
        }),
    )
    .await
    .unwrap();
    assert!(revision_targets(&obs.serving_workers().await.unwrap(), &revision_policy()).is_empty());
}
