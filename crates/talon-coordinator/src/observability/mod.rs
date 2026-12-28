//! Coordinator metrics and shared-state readiness.

mod heartbeats;
mod metrics;
mod state;

pub use crate::api::admin::{admin_router, secured_admin_router, serve_admin, serve_admin_secured};
pub use metrics::{ControlOperation, CoordinatorConnectionGuard, CoordinatorMetrics};
pub use state::CoordinatorObservability;
#[cfg(test)]
pub(crate) use state::{observability, observability_with_state_failure_grace, worker_status};

use std::time::{SystemTime, UNIX_EPOCH};

use crate::StateStoreError;

pub(crate) fn state_error_kind(error: &StateStoreError) -> &'static str {
    match error {
        StateStoreError::Authentication { .. } => "authentication",
        StateStoreError::PermissionDenied { .. } => "permission_denied",
        StateStoreError::Timeout { .. } => "timeout",
        StateStoreError::Unavailable { .. } => "unavailable",
        StateStoreError::Compacted { .. } => "compacted",
        StateStoreError::WatchLagged { .. } => "watch_lagged",
        StateStoreError::InvalidRegistry { .. }
        | StateStoreError::InvalidRecord(_)
        | StateStoreError::InvalidLeaseTtl(_)
        | StateStoreError::InvalidRevision { .. } => "invalid",
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Simulate a crash after the first ready lease but before the registry write.
#[cfg(any(test, feature = "state-store-testkit"))]
#[doc(hidden)]
pub async fn assert_orphaned_lease_delays_registration(
    harness: &impl crate::state_store::testkit::StoreContractHarness,
    cluster: &str,
) {
    use crate::state_store::testkit::worker_status;
    use crate::Membership;
    use std::time::Duration;
    use talon_core::worker_membership::{InstanceState, MemberRegistry};
    use talon_core::{NodeId, NodeInfo, NodeRole};

    let store = harness.store();
    let obs = CoordinatorObservability::new(
        cluster.into(),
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
    let mut first = worker_status("w", "inc-1", 1);
    first.cluster_id = cluster.into();
    store
        .upsert_instance(first.clone(), harness.lease_ttl())
        .await
        .unwrap();
    let mut next = worker_status("w", "inc-2", 1);
    next.cluster_id = cluster.into();
    assert_eq!(
        obs.receive_instance(next.clone(), ttl, &membership)
            .await
            .unwrap(),
        (false, true)
    );
    assert!(obs.worker_registry().await.unwrap().revision.is_none());
    assert!(obs.worker_discovery().await.unwrap().workers.is_empty());
    assert!(!store.snapshot(cluster).await.unwrap().nodes[0].ready);

    // Even a caller with an earlier, conflict-free snapshot cannot commit.
    let mut proposed = MemberRegistry::default();
    proposed.register("w", None).unwrap();
    assert!(matches!(
        store
            .compare_member_registry(cluster, None, &proposed, Some(&next))
            .await,
        Err(StateStoreError::InvalidRegistry { .. })
    ));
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
