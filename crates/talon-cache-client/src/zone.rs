use std::future::Future;
use std::sync::Arc;

use talon_core::worker_membership::WorkerDiscovery;
use tokio::sync::OnceCell;

/// Local overrides and optional Kubernetes fallback for worker discovery.
#[derive(Clone, Default)]
pub struct ZonePolicy {
    zone: Option<String>,
    affinity: Option<bool>,
    explicit: bool,
    node_zone: Option<Arc<OnceCell<Option<String>>>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EffectiveZone {
    pub(crate) zone: Option<String>,
    pub(crate) affinity: bool,
}

impl ZonePolicy {
    /// Set explicit API options and skip automatic zone discovery.
    pub fn explicit(zone: Option<String>, affinity: bool) -> Self {
        Self {
            zone,
            affinity: Some(affinity),
            explicit: true,
            node_zone: None,
        }
    }

    /// Read deployment overrides without contacting Kubernetes.
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Parse deployment overrides using the supplied environment lookup.
    pub fn from_lookup(mut get: impl FnMut(&str) -> Option<String>) -> Result<Self, String> {
        let mut value = |key| get(key).filter(|value| !value.trim().is_empty());
        let zone = value("TALON_ZONE");
        if zone.as_ref().is_some_and(|zone| zone.len() > 256) {
            return Err("zone must contain 1..=256 bytes".into());
        }
        let affinity = value("TALON_ZONE_AFFINITY")
            .map(|value| {
                talon_core::parse_bool_value(&value)
                    .ok_or_else(|| "TALON_ZONE_AFFINITY must be a boolean".to_owned())
            })
            .transpose()?;
        let node_zone = (zone.is_none()
            && value("TALON_NODE_NAME").is_some()
            && value("KUBERNETES_SERVICE_HOST").is_some())
        .then(|| Arc::new(OnceCell::new()));
        Ok(Self {
            zone,
            affinity,
            explicit: false,
            node_zone,
        })
    }

    /// The explicit affinity setting, if configured.
    pub fn affinity_override(&self) -> Option<bool> {
        self.affinity
    }

    pub(crate) async fn resolve(&self, view: &WorkerDiscovery) -> EffectiveZone {
        self.resolve_with(view, || async { talon_backend::resolve_zone().await.zone })
            .await
    }

    pub(crate) fn resolve_cached(&self, view: &WorkerDiscovery) -> EffectiveZone {
        let zone = self
            .zone
            .as_ref()
            .or_else(|| view.client_zone.as_ref().filter(|_| !self.explicit))
            .or_else(|| self.node_zone.as_ref()?.get()?.as_ref())
            .filter(|zone| !zone.trim().is_empty())
            .cloned();
        EffectiveZone {
            affinity: self.affinity.unwrap_or(view.zone_affinity),
            zone,
        }
    }

    async fn resolve_with<F: Future<Output = Option<String>>>(
        &self,
        view: &WorkerDiscovery,
        lookup: impl FnOnce() -> F,
    ) -> EffectiveZone {
        if self.zone.is_none() && view.client_zone.is_none() {
            if let Some(node_zone) = &self.node_zone {
                node_zone
                    .get_or_init(|| async {
                        lookup()
                            .await
                            .filter(|zone| !zone.trim().is_empty() && zone.len() <= 256)
                    })
                    .await;
            }
        }
        self.resolve_cached(view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn discovery_precedence_and_lazy_node_fallback() {
        let mut view = WorkerDiscovery {
            topology_token: 1,
            state_token: 1,
            valid_for_ms: 1,
            zone_affinity: true,
            client_zone: Some("coordinator".into()),
            workers: vec![],
        };
        let policy = ZonePolicy::from_lookup(|key| match key {
            "TALON_NODE_NAME" | "KUBERNETES_SERVICE_HOST" => Some("configured".into()),
            _ => None,
        })
        .unwrap();
        let skip_lookup = || async { panic!("unexpected node lookup") };
        let resolved = policy.resolve_with(&view, skip_lookup).await;
        assert_eq!(resolved.zone.as_deref(), Some("coordinator"));
        assert!(resolved.affinity);

        view.client_zone = None;
        let resolved = policy
            .resolve_with(&view, || async { Some("node".into()) })
            .await;
        assert_eq!(resolved.zone.as_deref(), Some("node"));
        assert_eq!(policy.resolve_with(&view, skip_lookup).await, resolved);

        view.client_zone = Some("coordinator".into());
        let overrides = ZonePolicy::from_lookup(|key| match key {
            "TALON_ZONE" => Some("explicit".into()),
            "TALON_ZONE_AFFINITY" => Some("false".into()),
            _ => None,
        })
        .unwrap();
        let resolved = overrides.resolve_with(&view, skip_lookup).await;
        assert_eq!(resolved.zone.as_deref(), Some("explicit"));
        assert!(!resolved.affinity);
        let resolved = ZonePolicy::explicit(None, true)
            .resolve_with(&view, skip_lookup)
            .await;
        assert_eq!(resolved.zone, None);
        assert!(resolved.affinity);
        assert_eq!(
            ZonePolicy::default().resolve_cached(&view).zone.as_deref(),
            Some("coordinator")
        );
    }
}
