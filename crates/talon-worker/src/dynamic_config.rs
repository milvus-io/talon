//! ConfigMap-projected file loading, validation, and last-good runtime state.
use crate::{Worker, WorkerObservability, WorkerRuntime};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use talon_backend::routing::SharedBrokerEndpoint;
use talon_core::dynamic_config::WorkerDynamicConfig;

const RELOAD_INTERVAL: Duration = Duration::from_secs(5);
const READ_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Default, Serialize)]
pub struct ConfigReloadStatus {
    pub enabled: bool,
    pub applied_hash: Option<String>,
    pub observed_hash: Option<String>,
    pub last_error: Option<String>,
    pub config: Option<WorkerDynamicConfig>,
    pub effective_config: Option<serde_json::Value>,
    pub desired_config: Option<serde_json::Value>,
    pub restart_required: bool,
    pub pending_restart_fields: Vec<String>,
}

#[derive(Default)]
pub struct DynamicConfig {
    status: ConfigReloadStatus,
    startup: Option<talon_core::WorkerConfig>,
    env: talon_core::WorkerConfigPatch,
    cli: talon_core::WorkerConfigPatch,
    broker_endpoint: Option<SharedBrokerEndpoint>,
    last_good_inputs: Option<ReloadInputs>,
    status_changed: bool,
}
type ContentHash = [u8; 32];

struct ReloadInputs {
    config: ContentHash,
    policy: Option<(PathBuf, ContentHash)>,
}

fn policy_snapshot(path: &Path) -> Result<(String, ContentHash), String> {
    let content = std::fs::read_to_string(path)
        .map_err(|error| format!("failed to read configured namespace policy: {error}"))?;
    let hash = Sha256::digest(content.as_bytes()).into();
    Ok((content, hash))
}

impl DynamicConfig {
    pub fn new(
        startup: talon_core::WorkerConfig,
        env: talon_core::WorkerConfigPatch,
        cli: talon_core::WorkerConfigPatch,
    ) -> Self {
        let effective = serde_json::to_value(&startup).expect("worker config serialization");
        Self {
            status: ConfigReloadStatus {
                effective_config: Some(effective),
                ..Default::default()
            },
            startup: Some(startup),
            env,
            cli,
            ..Default::default()
        }
    }

    pub fn with_broker_endpoint(mut self, endpoint: Option<SharedBrokerEndpoint>) -> Self {
        self.broker_endpoint = endpoint;
        self
    }

    pub fn status(&self) -> ConfigReloadStatus {
        self.status.clone()
    }

    fn take_changed_status(&mut self) -> Option<ConfigReloadStatus> {
        std::mem::take(&mut self.status_changed).then(|| self.status())
    }

    pub fn record_error(&mut self, error: String) {
        let error: String = error.chars().take(256).collect();
        if self.status.last_error.as_ref() != Some(&error) {
            tracing::warn!(%error, "worker runtime configuration rejected; retaining last good settings");
            self.status_changed = true;
        }
        self.status.enabled = true;
        self.status.last_error = Some(error);
    }

    pub fn apply_runtime(&mut self, text: &str, runtime: &WorkerRuntime) -> bool {
        let config_hash: ContentHash = Sha256::digest(text.as_bytes()).into();
        let mut policy_override = None;
        if let Some(last) = self
            .last_good_inputs
            .as_ref()
            .filter(|last| last.config == config_hash)
        {
            if let Some((path, previous)) = &last.policy {
                match policy_snapshot(path) {
                    Ok((source, hash)) if hash != *previous => {
                        policy_override = Some((path.clone(), source, hash));
                    }
                    Ok(_) => {}
                    Err(error) => {
                        self.record_error(error);
                        return false;
                    }
                }
            }
            if policy_override.is_none() {
                self.status_changed |= self.status.last_error.take().is_some();
                return true;
            }
        }
        let mut loaded_policy = None;
        let result = (|| -> Result<(), String> {
            let mut broker_update = None;
            let (next, views) = if let Some(startup) = &self.startup {
                let document = talon_core::dynamic_config::WorkerConfigDocument::parse(text)?;
                let desired = talon_core::WorkerConfig::resolve_with_policy(
                    document.patch,
                    self.env.clone(),
                    self.cli.clone(),
                    |path| {
                        let (source, hash) = match policy_override.take() {
                            Some((cached_path, source, hash)) if cached_path == path => {
                                (source, hash)
                            }
                            _ => policy_snapshot(path).map_err(talon_core::Error::Other)?,
                        };
                        loaded_policy = Some((path.to_path_buf(), hash));
                        talon_core::ObjectNamespacePolicy::from_toml(&source)
                    },
                )
                .map_err(|_| "worker configuration validation failed".to_string())?;
                let mut desired_view = serde_json::to_value(&desired).map_err(|e| e.to_string())?;
                let mut effective = serde_json::to_value(startup).map_err(|e| e.to_string())?;
                let mut next = WorkerDynamicConfig::from_config(&desired);
                for field in talon_core::dynamic_config::HOT_FIELDS {
                    effective[*field] = desired_view[*field].clone();
                }
                effective["namespace_rules"] = desired_view["namespace_rules"].clone();
                // Keep the actual namespace storage layout until restart.
                let mut namespace_names = std::collections::BTreeSet::new();
                namespace_names.extend(startup.namespaces.keys().cloned());
                namespace_names.extend(desired.namespaces.keys().cloned());
                namespace_names.extend(document.tuning.namespaces.keys().cloned());
                for name in namespace_names {
                    let namespace = talon_core::NamespaceId::named(&name);
                    let tti_hours = desired.namespace_tti_hours(&name);
                    let limits = desired.rate_limits.limits_for(&namespace);
                    next.namespaces.insert(
                        name.clone(),
                        talon_core::dynamic_config::NamespaceDynamicConfig {
                            page_tti_hours: Some(tti_hours),
                            rate_limits: None,
                        },
                    );
                    let mut own = serde_json::to_value(
                        startup.namespaces.get(&name).cloned().unwrap_or_default(),
                    )
                    .map_err(|e| e.to_string())?;
                    own["page_tti_hours"] = tti_hours.into();
                    own["rate_limits"] = serde_json::to_value(limits).map_err(|e| e.to_string())?;
                    effective["namespaces"][&name] = own;
                    desired_view["namespaces"][&name] = serde_json::to_value(
                        desired.namespaces.get(&name).cloned().unwrap_or_default(),
                    )
                    .map_err(|e| e.to_string())?;
                    desired_view["namespaces"][&name]["page_tti_hours"] = tti_hours.into();
                    desired_view["namespaces"][&name]["rate_limits"] =
                        serde_json::to_value(limits).map_err(|e| e.to_string())?;
                }
                next.validate()?;
                let mut pending: Vec<String> = desired_view
                    .as_object()
                    .unwrap()
                    .iter()
                    .filter(|(key, value)| effective.get(*key) != Some(*value))
                    .map(|(key, _)| key.clone())
                    .collect();
                if desired.namespace_policy_path == startup.namespace_policy_path
                    && desired.namespace_policy != startup.namespace_policy
                {
                    pending.push("namespace_policy".into());
                }
                if desired.broker_origin != startup.broker_origin {
                    pending.push("broker".into());
                }
                if self.broker_endpoint.is_some() && desired.credential_endpoint.is_some() {
                    broker_update = desired.credential_endpoint;
                } else if desired.credential_endpoint != startup.credential_endpoint {
                    pending.push("credential_endpoint".into());
                }
                pending.sort_unstable();
                (next, Some((effective, desired_view, pending)))
            } else {
                (WorkerDynamicConfig::parse(text)?, None)
            };
            runtime.validate_dynamic_tti(&next)?;
            if self.status.config.as_ref() != Some(&next) {
                let limiter = runtime.rate_limiter();
                let policy = next.effective_rate_limits(limiter.startup_policy());
                if !limiter.has_policy(&policy) {
                    limiter.update(policy).map_err(|e| e.to_string())?;
                }
                runtime.update_dynamic_settings(next.clone());
                self.status.config = Some(next);
            }
            if let (Some(current), Some(endpoint)) = (&self.broker_endpoint, broker_update) {
                if current.load().as_ref() != &endpoint {
                    current.store(Arc::new(endpoint));
                }
            }
            if let Some((effective, desired, pending)) = views {
                self.status.effective_config = Some(effective);
                self.status.desired_config = Some(desired);
                self.status.restart_required = !pending.is_empty();
                self.status.pending_restart_fields = pending;
            }
            self.status.enabled = true;
            let hash = format!("{:x}", sha2::digest::Output::<Sha256>::from(config_hash));
            self.status.observed_hash = Some(hash.clone());
            self.status.applied_hash = (!self.status.restart_required).then_some(hash);
            self.status.last_error = None;
            self.status_changed = true;
            self.last_good_inputs = Some(ReloadInputs {
                config: config_hash,
                policy: loaded_policy,
            });
            Ok(())
        })();
        match result {
            Ok(()) => true,
            Err(error) => {
                self.record_error(error);
                false
            }
        }
    }
}

/// Reopen the projected path on every check; Kubernetes replaces its symlink target.
pub async fn read_snapshot(path: &Path) -> std::io::Result<String> {
    use tokio::io::AsyncReadExt;
    let file = tokio::fs::File::open(path).await?;
    let mut text = String::new();
    file.take(65537).read_to_string(&mut text).await?;
    Ok(text)
}

pub async fn reload_once(
    path: &Path,
    state: &mut DynamicConfig,
    runtime: &WorkerRuntime,
    observability: &WorkerObservability,
) {
    match tokio::time::timeout(READ_TIMEOUT, read_snapshot(path)).await {
        Ok(Ok(text)) => {
            state.apply_runtime(&text, runtime);
        }
        Ok(Err(error)) => state.record_error(error.to_string()),
        Err(_) => state.record_error("configuration read timed out".into()),
    }
    if let Some(status) = state.take_changed_status() {
        observability.set_config_reload_status(status);
    }
}

pub fn spawn_reload(
    path: PathBuf,
    mut state: DynamicConfig,
    worker: Arc<Worker>,
    observability: Arc<WorkerObservability>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(RELOAD_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = observability.shutdown().stopped() => return,
                _ = ticker.tick() => reload_once(&path, &mut state, worker.default_runtime(), &observability).await,
            }
        }
    })
}
