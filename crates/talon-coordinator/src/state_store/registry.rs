//! Atomic persistent registry operations shared by every backend.
use super::{ClusterStateStore, StateBackend, StateStoreError, StateStoreResult, StoreRevision};
use talon_core::worker_membership::{MemberRegistry, WorkerDiscovery, WorkerMember};
use talon_core::NodeStatus;

pub const MAX_REGISTRY_BYTES: usize = 512 * 1024;
#[derive(Debug, Clone)]
pub struct RegistrySnapshot {
    pub value: MemberRegistry,
    pub revision: Option<StoreRevision>,
}

pub(crate) fn invalid(backend: StateBackend, detail: impl Into<String>) -> StateStoreError {
    StateStoreError::InvalidRegistry {
        backend,
        detail: detail.into(),
    }
}
pub(crate) fn encode(value: &MemberRegistry, backend: StateBackend) -> StateStoreResult<Vec<u8>> {
    value.validate().map_err(|e| invalid(backend, e))?;
    let bytes = serde_json::to_vec(value).map_err(|e| invalid(backend, e.to_string()))?;
    if bytes.len() > MAX_REGISTRY_BYTES {
        return Err(invalid(backend, "member registry exceeds 512 KiB limit"));
    }
    Ok(bytes)
}
#[cfg(any(feature = "etcd", feature = "kubernetes"))]
pub(crate) fn decode(bytes: &[u8], backend: StateBackend) -> StateStoreResult<MemberRegistry> {
    if bytes.len() > MAX_REGISTRY_BYTES {
        return Err(invalid(backend, "member registry exceeds size limit"));
    }
    let value: MemberRegistry =
        serde_json::from_slice(bytes).map_err(|e| invalid(backend, e.to_string()))?;
    value.validate().map_err(|e| invalid(backend, e))?;
    Ok(value)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistryWrite {
    Applied,
    RevisionMismatch,
    PreconditionFailed,
}

pub(crate) fn same_admission(previous: &NodeStatus, next: &NodeStatus) -> bool {
    previous.schema_version == next.schema_version
        && previous.cluster_id == next.cluster_id
        && previous.node == next.node
        && previous.incarnation_id == next.incarnation_id
        && previous.admin_address == next.admin_address
        && previous.build_version == next.build_version
        && previous.started_at_unix_ms == next.started_at_unix_ms
        && previous.health == next.health
        && previous.ready == next.ready
        && previous.labels == next.labels
}

pub(crate) fn matches_heartbeat(stored: &NodeStatus, expected: &NodeStatus) -> bool {
    stored.heartbeat_seq == expected.heartbeat_seq && same_admission(stored, expected)
}

/// Match the sole candidate that discovery would serve for this worker and zone.
pub(crate) fn permits_registration<'a>(
    cluster: &str,
    instances: impl IntoIterator<Item = &'a NodeStatus>,
    expected: &NodeStatus,
) -> bool {
    let zone = expected.labels.get(talon_core::NODE_ZONE_LABEL);
    let mut candidates = instances.into_iter().filter(|stored| {
        stored.cluster_id == cluster
            && stored.node.id == expected.node.id
            && stored.labels.get(talon_core::NODE_ZONE_LABEL) == zone
            && WorkerDiscovery::is_serving_candidate(stored)
    });
    candidates
        .next()
        .is_some_and(|stored| matches_heartbeat(stored, expected))
        && candidates.next().is_none()
}

/// Administrative mutations cannot be synthesized by heartbeats.
#[derive(Debug, Clone)]
pub enum MemberChange<'a> {
    Register(&'a NodeStatus),
    SetMember(WorkerMember),
}

pub async fn change(
    store: &dyn ClusterStateStore,
    cluster: &str,
    change: MemberChange<'_>,
) -> StateStoreResult<MemberRegistry> {
    for _ in 0..32 {
        let snapshot = store.member_registry(cluster).await?;
        let mut value = snapshot.value;
        let (registration, worker_id, zone, retired) = match &change {
            MemberChange::Register(status) => {
                let zone = status.labels.get(talon_core::NODE_ZONE_LABEL);
                let inserted = value
                    .register(&status.node.id.0, zone.map(String::as_str))
                    .map_err(|detail| invalid(store.backend(), detail))?;
                if !inserted {
                    return Ok(value);
                }
                (Some(*status), &status.node.id.0, zone, false)
            }
            MemberChange::SetMember(member) => {
                value.set_member(member.clone());
                (
                    None,
                    &member.worker_id,
                    member.zone.as_ref(),
                    member.retired,
                )
            }
        };
        value.sort_members();
        encode(&value, store.backend())?;
        match store
            .compare_member_registry(cluster, snapshot.revision.as_ref(), &value, registration)
            .await?
        {
            RegistryWrite::RevisionMismatch => continue,
            RegistryWrite::PreconditionFailed => {
                return Err(invalid(
                    store.backend(),
                    "registration lease changed, expired or conflicted",
                ));
            }
            RegistryWrite::Applied => {
                tracing::info!(
                    cluster,
                    worker_id,
                    ?zone,
                    retired,
                    topology_token = value.topology_token(),
                    "persistent membership changed"
                );
                return Ok(value);
            }
        }
    }
    Err(StateStoreError::Unavailable {
        backend: store.backend(),
        detail: "member registry write contention".into(),
    })
}

#[cfg(test)]
mod tests {
    use super::super::testkit::worker_status;
    use super::*;
    use crate::MemoryStateStore;
    use std::time::Duration;

    #[test]
    fn registration_ignores_instances_outside_the_serving_set() {
        let expected = worker_status("w", "inc-1", 1);
        let mut other = worker_status("w", "inc-2", 1);
        let allowed =
            |other: &NodeStatus| permits_registration("contract", [&expected, other], &expected);
        assert!(!allowed(&other));
        other.ready = false;
        assert!(allowed(&other));
        other.ready = true;
        other.health = talon_core::NodeHealth::Unhealthy;
        assert!(allowed(&other));
        other.health = talon_core::NodeHealth::Healthy;
        other
            .labels
            .insert(talon_core::NODE_ZONE_LABEL.into(), "elsewhere".into());
        assert!(allowed(&other));
        other.labels.clear();
        other.cluster_id = "elsewhere".into();
        assert!(allowed(&other));
    }

    #[test]
    #[cfg(any(feature = "etcd", feature = "kubernetes"))]
    fn malformed_registry_is_not_a_retryable_backend_outage() {
        let unsupported = serde_json::to_vec(&MemberRegistry {
            format_version: 2,
            ..Default::default()
        })
        .unwrap();
        for bytes in [
            b"{invalid".to_vec(),
            unsupported,
            vec![b' '; MAX_REGISTRY_BYTES + 1],
        ] {
            let error = decode(&bytes, StateBackend::Memory).unwrap_err();
            assert!(matches!(error, StateStoreError::InvalidRegistry { .. }));
            assert!(!error.is_retryable());
        }
        let oversized = MemberRegistry {
            members: vec![WorkerMember {
                worker_id: "x".repeat(257),
                zone: None,
                retired: false,
            }],
            ..Default::default()
        };
        assert!(!encode(&oversized, StateBackend::Memory)
            .unwrap_err()
            .is_retryable());
    }

    #[test]
    fn oversized_future_discovery_is_a_nonretryable_registry_error() {
        let registry = MemberRegistry {
            members: (0..2_000)
                .map(|n| WorkerMember {
                    worker_id: format!("w{n}"),
                    zone: None,
                    retired: false,
                })
                .collect(),
            ..Default::default()
        };
        assert!(serde_json::to_vec(&registry).unwrap().len() < MAX_REGISTRY_BYTES);
        let error = encode(&registry, StateBackend::Memory).unwrap_err();
        assert!(matches!(error, StateStoreError::InvalidRegistry { .. }));
        assert!(!error.is_retryable());
    }

    #[tokio::test]
    async fn registry_cas_and_retirement_are_persistent() {
        let store = MemoryStateStore::new();
        let mut status = worker_status("w", "inc-1", 0);
        status.cluster_id = "c".into();
        status
            .labels
            .insert(talon_core::NODE_ZONE_LABEL.into(), "z".into());
        store
            .upsert_instance(status.clone(), Duration::from_secs(30))
            .await
            .unwrap();
        let registration = MemberChange::Register(&status);
        change(&store, "c", registration.clone()).await.unwrap();
        let registered = store.member_registry("c").await.unwrap();
        let mut withdrawal = status.clone();
        withdrawal.heartbeat_seq += 1;
        withdrawal.ready = false;
        store
            .upsert_instance(withdrawal, Duration::from_secs(30))
            .await
            .unwrap();
        let unchanged = change(&store, "c", registration.clone()).await.unwrap();
        assert_eq!(unchanged, registered.value);
        assert_eq!(
            store.member_registry("c").await.unwrap().revision,
            registered.revision
        );
        change(
            &store,
            "c",
            MemberChange::SetMember(WorkerMember {
                worker_id: "w".into(),
                zone: Some("z".into()),
                retired: true,
            }),
        )
        .await
        .unwrap();
        assert!(change(&store, "c", registration).await.is_err());
        assert!(store.member_registry("c").await.unwrap().value.members[0].retired);
        assert!(store
            .member_registry("other")
            .await
            .unwrap()
            .value
            .members
            .is_empty());
    }
    #[tokio::test]
    async fn concurrent_registration_preserves_all_members() {
        let store = std::sync::Arc::new(MemoryStateStore::new());
        let mut tasks = tokio::task::JoinSet::new();
        for n in 0..32 {
            let store = store.clone();
            tasks.spawn(async move {
                let status = worker_status(&format!("w{n}"), "inc-1", 0);
                store
                    .upsert_instance(status.clone(), Duration::from_secs(30))
                    .await
                    .unwrap();
                change(store.as_ref(), "contract", MemberChange::Register(&status))
                    .await
                    .unwrap();
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        let registry = store.member_registry("contract").await.unwrap().value;
        assert_eq!(registry.members.len(), 32);
        assert!(registry
            .members
            .windows(2)
            .all(|pair| pair[0].worker_id < pair[1].worker_id));
    }

    #[test]
    fn replacement_retains_members_and_waits_for_ready_instances() {
        let mut current = MemberRegistry::default();
        current.register("w", Some("z")).unwrap();
        assert!(current.register("w", Some("other")).is_err());

        let mut replacement = MemberRegistry::default();
        assert!(replacement.validate_retained_members(&current).is_err());
        replacement.set_member(WorkerMember {
            worker_id: "w".into(),
            zone: Some("z".into()),
            retired: true,
        });
        replacement.validate_retained_members(&current).unwrap();

        let mut instance = worker_status("w", "inc-1", 0);
        assert!(replacement
            .validate_retirements(std::slice::from_ref(&instance))
            .is_err());
        instance.ready = false;
        replacement.validate_retirements(&[instance]).unwrap();
    }
    #[tokio::test]
    async fn instances_conflict_and_expire_without_changing_owners() {
        use talon_core::worker_membership::{InstanceState, WorkerDiscovery};
        let store = MemoryStateStore::new();
        let status = worker_status("w", "inc-1", 0);
        store
            .upsert_instance(status.clone(), Duration::from_secs(30))
            .await
            .unwrap();
        let registry = change(&store, "contract", MemberChange::Register(&status))
            .await
            .unwrap();
        let token = registry.topology_token();
        let view = WorkerDiscovery::retained(
            &registry,
            &store.instance_snapshot("contract").await.unwrap().nodes,
        );
        assert!(matches!(
            view.workers[0].state,
            InstanceState::Serving { .. }
        ));
        let stable_state = view.state_token;
        store
            .upsert_instance(worker_status("w", "inc-1", 1), Duration::from_millis(5))
            .await
            .unwrap();
        assert_eq!(
            WorkerDiscovery::retained(
                &registry,
                &store.instance_snapshot("contract").await.unwrap().nodes
            )
            .state_token,
            stable_state
        );
        store
            .upsert_instance(worker_status("w", "inc-2", 0), Duration::from_secs(10))
            .await
            .unwrap();
        let view = WorkerDiscovery::retained(
            &registry,
            &store.instance_snapshot("contract").await.unwrap().nodes,
        );
        assert!(matches!(view.workers[0].state, InstanceState::Conflict));
        assert_eq!(view.topology_token, token);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let view = WorkerDiscovery::retained(
            &registry,
            &store.instance_snapshot("contract").await.unwrap().nodes,
        );
        assert!(
            matches!(&view.workers[0].state, InstanceState::Serving { instance_id, .. } if instance_id == "inc-2")
        );
        assert_eq!(view.topology_token, token);
        assert!(store.snapshot("contract").await.unwrap().nodes.is_empty());
    }
}
