//! Reusable behavioral contract for production state-store implementations.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use talon_core::{
    NodeHealth, NodeId, NodeInfo, NodeMetricsSnapshot, NodeRole, NodeStatus,
    NODE_STATUS_SCHEMA_VERSION,
};

use super::{ClusterStateStore, NodeEventKind, StoreRevision, WriteDisposition};

#[async_trait]
pub trait StoreContractHarness {
    fn store(&self) -> Arc<dyn ClusterStateStore>;
    fn lease_ttl(&self) -> Duration;
    async fn elapse(&self, duration: Duration);
}

pub fn worker_status(node_id: &str, incarnation: &str, seq: u64) -> NodeStatus {
    NodeStatus {
        schema_version: NODE_STATUS_SCHEMA_VERSION,
        cluster_id: "contract".into(),
        node: NodeInfo {
            id: NodeId::new(node_id),
            address: format!("{node_id}:7001"),
            role: NodeRole::Worker,
        },
        incarnation_id: incarnation.into(),
        admin_address: Some(format!("{node_id}:8001")),
        build_version: "test".into(),
        started_at_unix_ms: if incarnation == "inc-1" { 1_000 } else { 2_000 },
        reported_at_unix_ms: if incarnation == "inc-1" {
            1_000 + seq
        } else {
            2_000 + seq
        },
        heartbeat_seq: seq,
        health: NodeHealth::Healthy,
        ready: true,
        metrics: NodeMetricsSnapshot {
            requests_total: seq,
            block_count: seq,
            ..Default::default()
        },
        labels: BTreeMap::new(),
    }
}

pub async fn assert_store_contract<H: StoreContractHarness>(harness: &H) {
    let store = harness.store();
    let ttl = harness.lease_ttl();

    let first = store
        .upsert_node(worker_status("w1", "inc-1", 0), ttl)
        .await
        .unwrap();
    assert_eq!(first.disposition, WriteDisposition::Applied);
    let duplicate = store
        .upsert_node(worker_status("w1", "inc-1", 0), ttl)
        .await
        .unwrap();
    assert_eq!(duplicate.disposition, WriteDisposition::Duplicate);
    assert_eq!(duplicate.revision, first.revision);

    let snapshot = store.snapshot("contract").await.unwrap();
    assert_eq!(snapshot.nodes.len(), 1);
    assert_eq!(snapshot.nodes[0].heartbeat_seq, 0);
    let mut watch = store
        .watch("contract", Some(&snapshot.revision))
        .await
        .unwrap();

    let newer = store
        .upsert_node(worker_status("w1", "inc-1", 2), ttl)
        .await
        .unwrap();
    assert_eq!(newer.disposition, WriteDisposition::Applied);
    let stale = store
        .upsert_node(worker_status("w1", "inc-1", 1), ttl)
        .await
        .unwrap();
    assert_eq!(stale.disposition, WriteDisposition::Stale);
    assert_eq!(stale.revision, newer.revision);

    let event = watch.next().await.unwrap();
    assert_eq!(event.kind, NodeEventKind::Upserted);
    assert_eq!(event.status.unwrap().heartbeat_seq, 2);

    let mut tasks = Vec::new();
    for seq in 3..=16 {
        let store = Arc::clone(&store);
        tasks.push(tokio::spawn(async move {
            store
                .upsert_node(worker_status("w1", "inc-1", seq), ttl)
                .await
                .unwrap()
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(
        store.snapshot("contract").await.unwrap().nodes[0].heartbeat_seq,
        16
    );

    let restarted = store
        .upsert_node(worker_status("w1", "inc-2", 0), ttl)
        .await
        .unwrap();
    assert_eq!(restarted.disposition, WriteDisposition::Applied);
    let old_incarnation = store
        .upsert_node(worker_status("w1", "inc-1", 99), ttl)
        .await
        .unwrap();
    assert_eq!(old_incarnation.disposition, WriteDisposition::Stale);

    let wrong_owner = store
        .remove_node("contract", &NodeId::new("w1"), "inc-1")
        .await
        .unwrap();
    assert_eq!(wrong_owner.disposition, WriteDisposition::Stale);
    let removed = store
        .remove_node("contract", &NodeId::new("w1"), "inc-2")
        .await
        .unwrap();
    assert_eq!(removed.disposition, WriteDisposition::Applied);
    assert!(store.snapshot("contract").await.unwrap().nodes.is_empty());

    store
        .upsert_node(worker_status("expiring", "inc-1", 0), ttl)
        .await
        .unwrap();
    let before_expiry = store.snapshot("contract").await.unwrap();
    let mut expiry_watch = store
        .watch("contract", Some(&before_expiry.revision))
        .await
        .unwrap();
    harness.elapse(ttl + Duration::from_millis(1)).await;
    assert!(store.snapshot("contract").await.unwrap().nodes.is_empty());
    let expired = expiry_watch.next().await.unwrap();
    assert_eq!(expired.kind, NodeEventKind::Removed);
    assert_eq!(expired.node_id, NodeId::new("expiring"));

    let health = store.check_ready().await.unwrap();
    assert_eq!(health.backend, store.backend());
    assert!(health.revision.is_some());

    let empty = StoreRevision::new("");
    assert!(empty.is_err());
}

/// Simulate a crash after the first ready lease but before the registry write.
pub async fn assert_orphaned_lease_delays_registration(harness: &impl StoreContractHarness) {
    use super::registry::RegistryWrite;
    use crate::{CoordinatorObservability, Membership};
    use talon_core::worker_membership::{InstanceState, MemberRegistry};

    let store = harness.store();
    let obs = CoordinatorObservability::new(
        "contract".into(),
        NodeInfo {
            id: NodeId::new("coordinator"),
            address: "coordinator:7000".into(),
            role: NodeRole::Coordinator,
        },
        "coordinator:8000".into(),
        Duration::from_secs(5),
        store.clone(),
    )
    .unwrap();
    obs.check_ready().await.unwrap();
    let membership = Membership::new();
    let ttl = Duration::from_secs(30);
    let first = worker_status("w", "inc-1", 1);
    store
        .upsert_instance(first.clone(), harness.lease_ttl())
        .await
        .unwrap();
    let mut next = worker_status("w", "inc-2", 1);
    assert_eq!(
        obs.receive_instance(next.clone(), ttl, &membership)
            .await
            .unwrap(),
        (false, true)
    );
    assert!(obs.worker_registry().await.unwrap().revision.is_none());
    assert!(obs.worker_discovery().await.unwrap().workers.is_empty());
    assert!(!store.snapshot("contract").await.unwrap().nodes[0].ready);

    // Even a caller with an earlier, conflict-free snapshot cannot commit.
    let mut proposed = MemberRegistry::default();
    proposed.register("w", None).unwrap();
    assert_eq!(
        store
            .compare_member_registry("contract", None, &proposed, Some(&next))
            .await
            .unwrap(),
        RegistryWrite::PreconditionFailed
    );
    harness.elapse(harness.lease_ttl()).await;
    next.heartbeat_seq += 1;
    assert_eq!(
        obs.receive_instance(next.clone(), ttl, &membership)
            .await
            .unwrap(),
        (true, true)
    );
    let view = obs.worker_discovery().await.unwrap();
    assert_eq!(view.workers.len(), 1);
    assert_eq!(
        view.workers[0].state,
        InstanceState::Serving {
            instance_id: next.incarnation_id,
            address: next.node.address,
        }
    );

    // After registration, conflicting incarnations remain visible to clients.
    assert!(!obs.report_instance(first, ttl).await.unwrap());
    assert_eq!(
        obs.worker_discovery().await.unwrap().workers[0].state,
        InstanceState::Conflict
    );
}

/// Shared persistent-membership contract, usable by real backend harnesses.
pub async fn assert_registry_contract(store: &dyn ClusterStateStore, cluster: &str) {
    use super::registry::{change, MemberChange, RegistryWrite};
    use talon_core::worker_membership::{MemberRegistry, WorkerMember};
    let initial = store.member_registry(cluster).await.unwrap();
    assert!(initial.revision.is_none());
    let mut status = worker_status("persistent", "inc-1", 1);
    status.cluster_id = cluster.into();
    let registration = MemberChange::Register(&status);
    assert!(change(store, cluster, registration.clone()).await.is_err());
    store
        .upsert_instance(status.clone(), Duration::from_secs(30))
        .await
        .unwrap();
    let mut mismatch = status.clone();
    mismatch.node.address = "other:7001".into();
    assert!(change(store, cluster, MemberChange::Register(&mismatch))
        .await
        .is_err());
    assert!(store
        .member_registry(cluster)
        .await
        .unwrap()
        .revision
        .is_none());
    let registered = change(store, cluster, registration.clone()).await.unwrap();
    assert_eq!(
        store
            .compare_member_registry(cluster, None, &registered, Some(&status))
            .await
            .unwrap(),
        RegistryWrite::RevisionMismatch
    );
    let old = store.member_registry(cluster).await.unwrap();
    change(
        store,
        cluster,
        MemberChange::SetMember(WorkerMember {
            worker_id: "persistent".into(),
            zone: Some("zone-a".into()),
            retired: false,
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        store
            .compare_member_registry(
                cluster,
                old.revision.as_ref(),
                &MemberRegistry::default(),
                None
            )
            .await
            .unwrap(),
        RegistryWrite::RevisionMismatch
    );
    change(
        store,
        cluster,
        MemberChange::SetMember(WorkerMember {
            worker_id: "persistent".into(),
            zone: None,
            retired: true,
        }),
    )
    .await
    .unwrap();
    assert!(change(store, cluster, registration).await.is_err());
    let result = store.member_registry(cluster).await.unwrap();
    assert!(result.value.members[0].retired);
}
