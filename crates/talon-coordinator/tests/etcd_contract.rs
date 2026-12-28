//! Behavioral contract suite for the etcd [`ClusterStateStore`] backend, run
//! against a real ephemeral etcd instance.
//!
//! The test is skipped unless `TALON_ETCD_TEST_ENDPOINT` points at a reachable
//! etcd (for example `127.0.0.1:2379`). CI starts an ephemeral etcd and sets the
//! variable; local runs without etcd skip cleanly.

#![cfg(all(feature = "etcd", feature = "state-store-testkit"))]

use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use etcd_client::Client;
use talon_coordinator::state_store::registry::{change, MemberChange};
use talon_coordinator::state_store::testkit::{
    assert_store_contract, worker_status, StoreContractHarness,
};
use talon_coordinator::{ClusterStateStore, EtcdStateStore, StateStoreError};
use talon_core::worker_membership::{InstanceState, MemberRegistry, WorkerDiscovery};
use tokio::sync::{Mutex, OwnedMutexGuard};

/// Lease TTL used for the contract run. Kept comfortably longer than the whole
/// suite's operation stream so records only disappear when we intend them to.
const LEASE_TTL: Duration = Duration::from_secs(4);

/// Extra slack added on top of the requested elapse so etcd has time to
/// actually revoke an expired lease before the harness inspects the snapshot.
const EXPIRY_SLACK: Duration = Duration::from_secs(3);

struct EtcdHarness {
    store: Arc<EtcdStateStore>,
    _guard: OwnedMutexGuard<()>,
}

#[async_trait]
impl StoreContractHarness for EtcdHarness {
    fn store(&self) -> Arc<dyn ClusterStateStore> {
        self.store.clone()
    }

    fn lease_ttl(&self) -> Duration {
        LEASE_TTL
    }

    async fn elapse(&self, duration: Duration) {
        // Real time only: etcd owns lease expiry, so wait long enough that a
        // lease whose TTL has passed is guaranteed to be revoked server-side.
        tokio::time::sleep(duration + EXPIRY_SLACK).await;
    }
}

fn unique_prefix() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("/talon-test/{}-{nanos}-{seq}", process::id())
}

async fn etcd_harness() -> Option<EtcdHarness> {
    let Ok(endpoint) = std::env::var("TALON_ETCD_TEST_ENDPOINT") else {
        eprintln!("skipping etcd contract test: TALON_ETCD_TEST_ENDPOINT is not set");
        return None;
    };
    // Unique prefixes isolate keys, but the contract compares server-wide revisions.
    static LOCK: OnceLock<Arc<Mutex<()>>> = OnceLock::new();
    let guard = LOCK
        .get_or_init(|| Arc::new(Mutex::new(())))
        .clone()
        .lock_owned()
        .await;
    let client = Client::connect([endpoint], None)
        .await
        .expect("connect to ephemeral etcd");
    let store = EtcdStateStore::from_client(client, unique_prefix(), Duration::from_secs(5))
        .expect("construct etcd store");
    Some(EtcdHarness {
        store: Arc::new(store),
        _guard: guard,
    })
}

#[tokio::test]
async fn orphaned_lease_delays_registration() {
    let Some(harness) = etcd_harness().await else {
        return;
    };
    talon_coordinator::observability::assert_orphaned_lease_delays_registration(
        &harness, "contract",
    )
    .await;
}

#[tokio::test]
async fn etcd_backend_passes_store_contract() {
    let Some(harness) = etcd_harness().await else {
        return;
    };
    talon_coordinator::state_store::testkit::assert_registry_contract(
        harness.store.as_ref(),
        "contract",
    )
    .await;
    assert_store_contract(&harness).await;
    assert!(
        harness
            .store
            .member_registry("contract")
            .await
            .unwrap()
            .value
            .members[0]
            .retired
    );
}

#[tokio::test]
async fn overlapping_cluster_prefixes_isolate_nodes_and_instances() {
    let Some(harness) = etcd_harness().await else {
        return;
    };
    let store = &harness.store;
    let mut local = worker_status("w", "inc-1", 1);
    local.cluster_id = "a".into();
    local
        .labels
        .insert(talon_core::NODE_ZONE_LABEL.into(), "z".into());
    let mut other = local.clone();
    other.cluster_id = "a/nodes/b".into();
    other.incarnation_id = "inc-2".into();
    for status in [&local, &other] {
        store.upsert_node(status.clone(), LEASE_TTL).await.unwrap();
        store
            .upsert_instance(status.clone(), LEASE_TTL)
            .await
            .unwrap();
    }
    for status in [local, other] {
        let cluster = &status.cluster_id;
        let (registry, inserted) = change(store.as_ref(), cluster, MemberChange::Register(&status))
            .await
            .unwrap();
        assert!(inserted);
        assert_eq!(
            store.snapshot(cluster).await.unwrap().nodes,
            std::slice::from_ref(&status)
        );
        let instances = store.instance_snapshot(cluster).await.unwrap();
        assert_eq!(instances.nodes, std::slice::from_ref(&status));
        assert_eq!(
            WorkerDiscovery::retained(&registry, &instances.nodes).workers[0].state,
            InstanceState::Serving {
                instance_id: status.incarnation_id,
                address: status.node.address
            }
        );
    }
}

#[tokio::test]
async fn registration_range_fences_only_the_reporting_worker() {
    let Some(harness) = etcd_harness().await else {
        return;
    };
    let store = &harness.store;
    let status = worker_status("w", "inc-1", 1);
    store
        .upsert_instance(status.clone(), LEASE_TTL)
        .await
        .unwrap();
    let mut proposed = MemberRegistry::default();
    proposed.register("w", None).unwrap();
    // Test a single CAS so a retry cannot hide an overly broad range.
    for worker in ["w", "w2"] {
        let (captured, resume) = store.pause_next_registration();
        let attempt = store.compare_member_registry("contract", None, &proposed, Some(&status));
        let race = async {
            captured.await.unwrap();
            let mut other = worker_status(worker, "inc-2", 1);
            other.ready = false;
            store.upsert_instance(other, LEASE_TTL).await.unwrap();
            resume.send(()).unwrap();
        };
        let (applied, ()) = tokio::join!(attempt, race);
        assert_eq!(applied.unwrap(), worker == "w2");
    }
}

#[tokio::test]
async fn registration_rechecks_eligibility_after_range_contention() {
    let Some(harness) = etcd_harness().await else {
        return;
    };
    let store = &harness.store;
    let mut withdrawal = worker_status("w", "inc-1", 2);
    withdrawal.ready = false;
    let mut unready = worker_status("w", "inc-2", 1);
    unready.ready = false;
    let ready = worker_status("w", "inc-2", 1);
    for (cluster, mut other, allowed) in [
        ("withdrawal", withdrawal, false),
        ("ready", ready, false),
        ("unready", unready, true),
    ] {
        let mut status = worker_status("w", "inc-1", 1);
        status.cluster_id = cluster.into();
        other.cluster_id = cluster.into();
        store
            .upsert_instance(status.clone(), LEASE_TTL)
            .await
            .unwrap();
        let (captured, resume) = store.pause_next_registration();
        let registering = change(store.as_ref(), cluster, MemberChange::Register(&status));
        let race = async {
            captured.await.unwrap();
            store.upsert_instance(other, LEASE_TTL).await.unwrap();
            resume.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(registering, race);
        if allowed {
            assert!(result.unwrap().1);
        } else {
            assert!(matches!(
                result,
                Err(StateStoreError::InvalidRegistry { .. })
            ));
        }
        let registry = store.member_registry(cluster).await.unwrap();
        assert_eq!(registry.revision.is_some(), allowed);
    }
}

#[tokio::test]
async fn withdrawal_on_last_registration_attempt_is_invalid_registry() {
    let Some(harness) = etcd_harness().await else {
        return;
    };
    let store = &harness.store;
    let status = worker_status("w", "inc-1", 1);
    store
        .upsert_instance(status.clone(), LEASE_TTL)
        .await
        .unwrap();
    let registering = change(store.as_ref(), "contract", MemberChange::Register(&status));
    tokio::pin!(registering);
    // Exhaust all but the last CAS with harmless unready sibling updates.
    for attempt in 1..=32 {
        let (captured, resume) = store.pause_next_registration();
        tokio::select! {
            result = &mut registering => panic!("finished before attempt {attempt}: {result:?}"),
            paused = captured => paused.unwrap(),
        }
        let mut update = if attempt == 32 {
            worker_status("w", "inc-1", 2)
        } else {
            worker_status("w", "inc-2", attempt)
        };
        update.ready = false;
        store.upsert_instance(update, LEASE_TTL).await.unwrap();
        resume.send(()).unwrap();
    }
    assert!(matches!(
        registering.await,
        Err(StateStoreError::InvalidRegistry { .. })
    ));
    let registry = store.member_registry("contract").await.unwrap();
    assert!(registry.revision.is_none());
}
