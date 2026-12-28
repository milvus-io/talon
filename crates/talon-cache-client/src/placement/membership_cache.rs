//! Last-good worker membership used for client-side block placement.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use talon_core::{worker_membership::WorkerDiscovery, CachePlacementTable, NodeInfo};

use super::zone::{EffectiveZone, ZonePolicy};
use crate::lock::RwLockExt;

/// One immutable membership view and its equality-only content token.
#[derive(Debug, Clone)]
pub struct MembershipSnapshot {
    /// Prebuilt O(1) placement index for the persistent logical workers.
    ///
    /// With zone affinity active this is built from the same-zone subset, so
    /// every ranking downstream stays inside the reader's zone (ADR 0006).
    pub placement: Arc<CachePlacementTable>,
    /// Equality-only topology token, independent of instance availability.
    pub epoch: u64,
    /// Worker zones by dialable address, for read classification.
    pub zones_by_address: Arc<HashMap<String, String>>,
    /// Serving instances keyed by logical worker ID. Missing IDs are offline or conflicted.
    pub instances: Arc<HashMap<String, (String, crate::WorkerClient)>>,
    /// Refresh scheduling hint only; requests use published availability.
    pub valid_until: std::time::Instant,
}

/// Bind the placement and read classification to the same publication.
#[derive(Clone)]
pub(crate) struct PublishedMembership {
    pub(crate) snapshot: MembershipSnapshot,
    pub(crate) effective_zone: EffectiveZone,
}

/// Short-TTL membership cache that retains stale data across refresh errors.
pub struct MembershipCache {
    ttl_ms: u64,
    zone_policy: ZonePolicy,
    entry: RwLock<Option<PublishedMembership>>,
}

impl MembershipCache {
    /// Create an empty cache that inherits zone policy from discovery.
    pub fn new(ttl_ms: u64) -> Self {
        Self {
            ttl_ms,
            zone_policy: ZonePolicy::default(),
            entry: RwLock::new(None),
        }
    }

    /// Configure zone-affine placement (ADR 0006). With `enabled` and a known
    /// `zone`, placement tables are built from the same-zone worker subset;
    /// an unknown zone or empty subset fails closed.
    pub fn with_zone_affinity(self, zone: Option<String>, enabled: bool) -> Self {
        self.with_zone_policy(ZonePolicy::explicit(zone, enabled))
    }

    /// Set deployment overrides and fallback for published membership.
    pub fn with_zone_policy(mut self, policy: ZonePolicy) -> Self {
        self.zone_policy = policy;
        self
    }

    pub(crate) fn empty_with_same_policy(&self) -> Self {
        Self::new(self.ttl_ms).with_zone_policy(self.zone_policy.clone())
    }

    /// Return the snapshot only while its refresh TTL is current.
    pub fn fresh(&self) -> Option<MembershipSnapshot> {
        self.entry.read_recover().as_ref().and_then(|entry| {
            (std::time::Instant::now() < entry.snapshot.valid_until).then(|| entry.snapshot.clone())
        })
    }

    /// Return the last successful snapshot regardless of age.
    pub fn last_good(&self) -> Option<MembershipSnapshot> {
        self.entry
            .read_recover()
            .as_ref()
            .map(|entry| entry.snapshot.clone())
    }

    pub(crate) fn last_published(&self) -> Option<PublishedMembership> {
        self.entry.read_recover().as_ref().cloned()
    }

    /// Install bounded instance discovery while reusing unchanged logical placement.
    /// This publishes immediately, using any already resolved Node fallback.
    pub fn replace(
        &self,
        view: WorkerDiscovery,
        observed: std::time::Instant,
        pool: &crate::ConnectionPool,
    ) -> MembershipSnapshot {
        let effective_zone = self.zone_policy.resolve_cached(&view);
        self.install(view, observed, pool, effective_zone)
    }

    /// Resolve the optional Node fallback and publish a one-shot discovery response.
    pub async fn replace_from_discovery(
        &self,
        view: WorkerDiscovery,
        observed: std::time::Instant,
        pool: &crate::ConnectionPool,
    ) -> MembershipSnapshot {
        let effective_zone = self.resolve_zone(&view).await;
        self.install(view, observed, pool, effective_zone)
    }

    pub(crate) async fn resolve_zone(&self, view: &WorkerDiscovery) -> EffectiveZone {
        self.zone_policy.resolve(view).await
    }

    pub(crate) fn install(
        &self,
        view: WorkerDiscovery,
        observed: std::time::Instant,
        pool: &crate::ConnectionPool,
        effective_zone: EffectiveZone,
    ) -> MembershipSnapshot {
        use talon_core::worker_membership::InstanceState;
        // Build the next view without blocking foreground snapshot readers.
        // Discovery has a single background publisher.
        let previous = self.last_published();
        let old = previous.as_ref().map(|entry| &entry.snapshot);
        // LOAD tracks placement identity. The cluster token also covers workers
        // outside the effective zone, so a changed token alone cannot invalidate it.
        let placement = match previous.as_ref() {
            Some(entry)
                if entry.snapshot.epoch == view.topology_token
                    && entry.effective_zone.affinity == effective_zone.affinity
                    && (!effective_zone.affinity
                        || entry.effective_zone.zone == effective_zone.zone) =>
            {
                entry.snapshot.placement.clone()
            }
            _ => {
                let mut ids: Vec<_> = view
                    .workers
                    .iter()
                    .filter(|worker| {
                        !effective_zone.affinity
                            || effective_zone
                                .zone
                                .as_ref()
                                .is_some_and(|zone| Some(zone) == worker.member.zone.as_ref())
                    })
                    .map(|worker| worker.member.worker_id.as_str())
                    .collect();
                ids.sort_unstable();
                ids.dedup();
                if let Some(snapshot) = old.filter(|snapshot| {
                    snapshot
                        .placement
                        .workers()
                        .iter()
                        .map(|node| node.id.0.as_str())
                        .eq(ids.iter().copied())
                }) {
                    snapshot.placement.clone()
                } else {
                    let nodes: Vec<_> = ids
                        .into_iter()
                        .map(|id| NodeInfo {
                            id: talon_core::NodeId::new(id),
                            address: String::new(),
                            role: talon_core::NodeRole::Worker,
                        })
                        .collect();
                    Arc::new(CachePlacementTable::new(&nodes))
                }
            }
        };
        let mut instances = HashMap::new();
        let mut zones = HashMap::new();
        for worker in &view.workers {
            if let InstanceState::Serving {
                instance_id,
                address,
            } = &worker.state
            {
                let existing = old.and_then(|s| s.instances.get(&worker.member.worker_id));
                let client = match existing {
                    Some((id, client)) if id == instance_id && client.addr() == address => {
                        client.clone()
                    }
                    _ => crate::WorkerClient::with_pool(address.clone(), Arc::new(pool.isolated())),
                };
                instances.insert(
                    worker.member.worker_id.clone(),
                    (instance_id.clone(), client),
                );
                if let Some(zone) = &worker.member.zone {
                    zones.insert(address.clone(), zone.clone());
                }
            }
        }
        let snapshot = MembershipSnapshot {
            placement,
            epoch: view.topology_token,
            zones_by_address: Arc::new(zones),
            instances: Arc::new(instances),
            valid_until: observed
                + std::time::Duration::from_millis(
                    view.valid_for_ms
                        .min(self.ttl_ms.max(1))
                        .min(talon_core::worker_membership::DISCOVERY_MAX_AGE_MS),
                ),
        };
        *self.entry.write_recover() = Some(PublishedMembership {
            snapshot: snapshot.clone(),
            effective_zone,
        });
        snapshot
    }
}

impl MembershipSnapshot {
    pub(crate) fn has_serving_workers(&self) -> bool {
        self.placement.workers().iter().any(|worker| {
            self.instances
                .get(&worker.id.0)
                .is_some_and(|(_, client)| !client.addr().is_empty())
        })
    }

    /// Rank logical candidates before resolving their published availability.
    pub(crate) fn candidates<'a>(
        &'a self,
        block: &'a talon_core::BlockId,
        replicas_k: u8,
    ) -> impl Iterator<Item = (&'a str, Result<crate::WorkerClient, crate::WorkerError>)> + 'a {
        self.placement
            .rank(block, usize::from(replicas_k.max(1)))
            .into_iter()
            .map(|owner| (owner.id.0.as_str(), self.instance(&owner.id.0)))
    }

    pub(crate) fn target_error(
        &self,
        worker_id: &str,
        source: crate::WorkerError,
    ) -> crate::BlockReadError {
        let (instance_id, client) = self.instances.get(worker_id).expect("selected instance");
        crate::BlockReadError::Target {
            worker_id: worker_id.into(),
            instance_id: instance_id.clone(),
            address: client.addr().into(),
            source,
        }
    }

    pub(crate) fn replica_error(
        &self,
        worker_id: &str,
        source: crate::WorkerError,
    ) -> crate::BlockReadError {
        let instance = self.instances.get(worker_id);
        crate::BlockReadError::AllReplicasFailed {
            worker: instance
                .map_or(worker_id, |(_, client)| client.addr())
                .into(),
            worker_id: worker_id.into(),
            instance_id: instance.map(|(id, _)| id.clone()),
            source,
        }
    }

    pub fn owner(
        &self,
        block: &talon_core::BlockId,
    ) -> Result<crate::WorkerClient, crate::BlockReadError> {
        let owner = self
            .placement
            .primary(block)
            .ok_or(crate::BlockReadError::NoOwners)?;
        self.instance(&owner.id.0).map_err(Into::into)
    }

    fn instance(&self, worker_id: &str) -> Result<crate::WorkerClient, crate::WorkerError> {
        self.instances
            .get(worker_id)
            .map(|(_, client)| client.clone())
            .ok_or_else(|| {
                crate::WorkerError::Remote(talon_transport::DataPlaneError {
                    code: talon_transport::DataErrorCode::Unavailable,
                    message: format!("worker {worker_id} is offline or has conflicting instances"),
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};
    use talon_core::worker_membership::*;

    fn view(zones: &[Option<&str>]) -> WorkerDiscovery {
        let members = zones
            .iter()
            .enumerate()
            .map(|(i, zone)| WorkerMember {
                worker_id: format!("w{i}"),
                zone: zone.map(str::to_owned),
                retired: false,
            })
            .collect::<Vec<_>>();
        let registry = MemberRegistry {
            format_version: 1,
            members,
        };
        WorkerDiscovery {
            topology_token: registry.topology_token(),
            state_token: 1,
            valid_for_ms: 500,
            zone_affinity: false,
            client_zone: None,
            workers: registry
                .members
                .into_iter()
                .map(|member| DiscoveredWorker {
                    state: InstanceState::Serving {
                        instance_id: format!("{}-instance", member.worker_id),
                        address: format!("{}:7001", member.worker_id),
                    },
                    member,
                })
                .collect(),
        }
    }

    #[test]
    fn discovery_lifetime_respects_server_client_and_thirty_second_bounds() {
        let pool = crate::ConnectionPool::new();
        let observed = Instant::now();
        for (advertised, configured, expected) in [
            (30_000, 30_000, 30_000),
            (60_000, 60_000, 30_000),
            (50, 30_000, 50),
            (30_000, 5_000, 5_000),
            (30_000, 0, 1),
            (0, 30_000, 0),
        ] {
            let cache = MembershipCache::new(configured);
            let mut discovery = view(&[None]);
            discovery.valid_for_ms = advertised;
            let snapshot = cache.replace(discovery, observed, &pool);
            assert_eq!(
                snapshot.valid_until,
                observed + Duration::from_millis(expected)
            );
        }
        let cache = MembershipCache::new(30_000);
        let mut discovery = view(&[None]);
        discovery.valid_for_ms = 30_000;
        cache.replace(discovery.clone(), observed - Duration::from_secs(1), &pool);
        assert!(
            cache.fresh().is_some(),
            "discovery survives the old 500ms limit"
        );
        cache.replace(discovery, observed - Duration::from_secs(31), &pool);
        assert!(cache.fresh().is_none());
    }

    #[test]
    fn expiry_marks_refresh_due_but_retains_published_snapshot() {
        let cache = MembershipCache::new(100);
        let pool = crate::ConnectionPool::new();
        let observed = Instant::now();
        let snapshot = cache.replace(view(&[None]), observed, &pool);
        assert_eq!(snapshot.valid_until, observed + Duration::from_millis(100));
        assert!(cache.fresh().is_some());
        cache.replace(view(&[None]), observed - Duration::from_secs(1), &pool);
        assert!(cache.fresh().is_none());
        assert!(cache.last_good().is_some());
    }

    #[test]
    fn affinity_tracks_logical_zones_and_rejects_unknown_zones() {
        let pool = crate::ConnectionPool::new();
        let cache = MembershipCache::new(500).with_zone_affinity(Some("a".into()), true);
        let first = cache.replace(view(&[None, None]), Instant::now(), &pool);
        assert_eq!(first.placement.workers().len(), 0);

        let second = cache.replace(view(&[Some("a"), Some("b")]), Instant::now(), &pool);
        assert_ne!(first.epoch, second.epoch);
        assert_eq!(second.placement.workers().len(), 1);
        assert_eq!(second.placement.workers()[0].id.0, "w0");

        assert_eq!(second.zones_by_address.get("w1:7001").unwrap(), "b");
        for (zone, enabled) in [(Some("a".into()), false), (None, true)] {
            let cache = MembershipCache::new(500).with_zone_affinity(zone, enabled);
            let snapshot = cache.replace(view(&[Some("a"), Some("b")]), Instant::now(), &pool);
            assert_eq!(
                snapshot.placement.workers().len(),
                if enabled { 0 } else { 2 }
            );
        }
    }

    #[test]
    fn remote_changes_publish_fresh_discovery_without_replacing_local_placement() {
        let cache = MembershipCache::new(500);
        let pool = crate::ConnectionPool::new();
        let now = Instant::now();
        let mut local = view(&[Some("a"), Some("a")]);
        let first = cache.replace(local.clone(), now, &pool);
        local.zone_affinity = true;
        local.client_zone = Some("a".into());
        let scoped = cache.replace(local.clone(), now, &pool);
        assert!(Arc::ptr_eq(&first.placement, &scoped.placement));
        assert_eq!(
            cache.last_published().unwrap().effective_zone,
            EffectiveZone {
                zone: Some("a".into()),
                affinity: true,
            }
        );

        let mut expanded = view(&[Some("a"), Some("a"), Some("b")]);
        expanded.zone_affinity = true;
        expanded.client_zone = Some("a".into());
        expanded.workers.reverse();
        let epoch = expanded.topology_token;
        let later = now + Duration::from_secs(1);
        let added = cache.replace(expanded, later, &pool);
        assert_ne!(added.epoch, scoped.epoch);
        assert_eq!(added.epoch, epoch);
        assert!(Arc::ptr_eq(&scoped.placement, &added.placement));
        assert_eq!(added.instances["w2"].0, "w2-instance");
        assert_eq!(added.zones_by_address["w2:7001"], "b");
        assert_eq!(added.valid_until, later + Duration::from_millis(500));

        let removed = cache.replace(local, later, &pool);
        assert!(Arc::ptr_eq(&added.placement, &removed.placement));
        assert_eq!(removed.epoch, scoped.epoch);
        assert!(!removed.instances.contains_key("w2"));
        assert!(!removed.zones_by_address.contains_key("w2:7001"));
    }

    #[test]
    fn placement_tracks_additions_removals_and_retirements_in_scope() {
        let pool = crate::ConnectionPool::new();
        for (affinity, zone, changes) in [(true, "a", true), (true, "b", false), (false, "b", true)]
        {
            let cache = MembershipCache::new(500).with_zone_affinity(Some("a".into()), affinity);
            let install = |registry: &MemberRegistry| {
                cache.replace(
                    WorkerDiscovery::retained(registry, &[]),
                    Instant::now(),
                    &pool,
                )
            };
            let mut registry = MemberRegistry::default();
            registry.register("first", Some("a")).unwrap();
            let initial = install(&registry);
            registry.register("second", Some(zone)).unwrap();
            let added = install(&registry);
            assert_eq!(!Arc::ptr_eq(&initial.placement, &added.placement), changes);
            registry.members[1].retired = true;
            let retired = install(&registry);
            assert_ne!(added.epoch, retired.epoch);
            assert_eq!(!Arc::ptr_eq(&added.placement, &retired.placement), changes);
            registry.members[1].retired = false;
            let restored = install(&registry);
            registry.members.pop();
            let removed = install(&registry);
            assert_eq!(
                !Arc::ptr_eq(&restored.placement, &removed.placement),
                changes
            );
        }
    }

    #[test]
    fn local_candidates_preserve_ownership_and_recover_locally() {
        let pool = crate::ConnectionPool::new();
        let cache = MembershipCache::new(500).with_zone_affinity(Some("a".into()), true);
        let mut discovery = view(&[Some("a"), Some("b")]);
        let block = talon_core::BlockId::new(
            talon_core::ObjectId::new(talon_core::Backend::S3, "bucket", "key"),
            0,
            64,
            talon_core::Version::new("v"),
        );
        let first = cache.replace(discovery.clone(), Instant::now(), &pool);
        for state in [InstanceState::Offline, InstanceState::Conflict] {
            discovery.workers[0].state = state;
            let snapshot = cache.replace(discovery.clone(), Instant::now(), &pool);
            assert!(Arc::ptr_eq(&first.placement, &snapshot.placement));
            assert!(
                snapshot.owner(&block).is_err(),
                "LOAD cannot remap the primary"
            );
            let candidates: Vec<_> = snapshot.candidates(&block, 8).collect();
            assert_eq!(candidates.len(), 1);
            assert_eq!(candidates[0].0, "w0");
            assert!(candidates[0].1.is_err());
        }
        let recovered = cache.replace(view(&[Some("a"), Some("b")]), Instant::now(), &pool);
        assert!(Arc::ptr_eq(&first.placement, &recovered.placement));
        assert_eq!(recovered.owner(&block).unwrap().addr(), "w0:7001");
        for zone in [None, Some("absent".into())] {
            let strict = MembershipCache::new(500)
                .with_zone_affinity(zone, true)
                .replace(view(&[Some("a"), Some("b")]), Instant::now(), &pool);
            assert_eq!(strict.placement.worker_count(), 0);
            assert!(strict.owner(&block).is_err());
            assert_eq!(strict.candidates(&block, 8).count(), 0);
        }
    }

    #[test]
    fn logical_topology_survives_offline_address_and_instance_changes() {
        use talon_core::worker_membership::*;
        let cache = MembershipCache::new(30_000).with_zone_affinity(Some("a".into()), true);
        let pool = crate::ConnectionPool::new();
        let mut view = WorkerDiscovery {
            topology_token: 7,
            state_token: 1,
            valid_for_ms: 500,
            zone_affinity: false,
            client_zone: None,
            workers: vec![
                DiscoveredWorker {
                    member: WorkerMember {
                        worker_id: "local".into(),
                        zone: Some("a".into()),
                        retired: false,
                    },
                    state: InstanceState::Serving {
                        instance_id: "old".into(),
                        address: "127.0.0.1:1".into(),
                    },
                },
                DiscoveredWorker {
                    member: WorkerMember {
                        worker_id: "remote".into(),
                        zone: Some("b".into()),
                        retired: false,
                    },
                    state: InstanceState::Serving {
                        instance_id: "remote".into(),
                        address: "127.0.0.1:2".into(),
                    },
                },
            ],
        };
        let first = cache.replace(view.clone(), std::time::Instant::now(), &pool);
        let block = talon_core::BlockId::new(
            talon_core::ObjectId::new(talon_core::Backend::S3, "b", "key"),
            0,
            64,
            talon_core::Version::new("v"),
        );
        assert_eq!(first.owner(&block).unwrap().addr(), "127.0.0.1:1");
        view.workers[0].state = InstanceState::Offline;
        let offline = cache.replace(view.clone(), std::time::Instant::now(), &pool);
        assert!(Arc::ptr_eq(&first.placement, &offline.placement));
        assert!(offline.owner(&block).is_err());

        view.workers[0].state = InstanceState::Conflict;
        let conflict = cache.replace(view.clone(), std::time::Instant::now(), &pool);
        assert!(Arc::ptr_eq(&first.placement, &conflict.placement));
        assert!(conflict.owner(&block).is_err());
        view.workers[0].state = InstanceState::Serving {
            instance_id: "new".into(),
            address: "127.0.0.1:3".into(),
        };
        let changed = cache.replace(view.clone(), std::time::Instant::now(), &pool);
        assert!(Arc::ptr_eq(&first.placement, &changed.placement));
        assert_eq!(changed.owner(&block).unwrap().addr(), "127.0.0.1:3");
        let expired = cache.replace(
            view,
            std::time::Instant::now() - std::time::Duration::from_secs(1),
            &pool,
        );
        assert_eq!(expired.owner(&block).unwrap().addr(), "127.0.0.1:3");
        assert!(cache.fresh().is_none());
        assert!(cache.last_good().is_some());
    }
}
