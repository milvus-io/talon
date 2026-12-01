//! Complete runtime overrides loaded from a local or ConfigMap-projected file.
use crate::RateLimitPolicy;
use serde::{Deserialize, Serialize};

/// Only fields with live runtime consumers belong in this contract.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerDynamicConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limits: Option<RateLimitPolicy>,
    #[serde(default)]
    pub namespaces: std::collections::BTreeMap<String, NamespaceDynamicConfig>,
    #[serde(default)]
    pub namespace_rules: Vec<crate::namespace_rules::NamespaceRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_tti_hours: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paged_miss_run_concurrency: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_scan_batch_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_delete_batch_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_io_max_mb_per_sec: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_delete_max_per_sec: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub async_eviction_high_watermark: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub async_eviction_low_watermark: Option<f64>,
}
impl WorkerDynamicConfig {
    pub fn validate(&self) -> Result<(), String> {
        crate::namespace_rules::validate(&self.namespace_rules).map_err(|e| e.to_string())?;
        for rule in &self.namespace_rules {
            NamespaceDynamicConfig {
                page_tti_hours: rule.config.page_tti_hours,
                rate_limits: rule.config.rate_limits,
            }
            .validate()?;
        }
        if let Some(hours) = self.page_tti_hours {
            crate::config::checked_tti_ms(hours).map_err(|e| e.to_string())?;
        }
        crate::config::validate_namespace_config_count(self.namespaces.len())
            .map_err(|e| e.to_string())?;
        for (name, config) in &self.namespaces {
            crate::NamespaceId::named(name)
                .validate()
                .map_err(|e| e.to_string())?;
            config.validate()?;
        }
        if let Some(policy) = &self.rate_limits {
            crate::config::validate_worker_rate_limits(policy).map_err(|e| e.to_string())?;
        }
        if self.paged_miss_run_concurrency == Some(0) {
            return Err("paged_miss_run_concurrency must be > 0".into());
        }
        for (name, size) in [
            (
                "background_scan_batch_size",
                self.background_scan_batch_size,
            ),
            (
                "background_delete_batch_size",
                self.background_delete_batch_size,
            ),
        ] {
            if let Some(size) = size {
                crate::config::validate_batch_size(name, size).map_err(|e| e.to_string())?;
            }
        }
        if self
            .background_io_max_mb_per_sec
            .is_some_and(|rate| rate > u64::MAX / 1_000_000)
        {
            return Err("background I/O rate overflows bytes per second".into());
        }
        match (
            self.async_eviction_low_watermark,
            self.async_eviction_high_watermark,
        ) {
            (Some(low), Some(high)) => {
                crate::config::validate_eviction_watermarks(low, high).map_err(|e| e.to_string())?
            }
            (None, None) => {}
            _ => {
                return Err("async eviction watermarks must be configured together".into());
            }
        }
        Ok(())
    }
    pub fn parse(text: &str) -> Result<Self, String> {
        let tuning = WorkerConfigDocument::parse(text)?.tuning;
        tuning.validate()?;
        Ok(tuning)
    }

    pub fn from_patch(patch: &crate::WorkerConfigPatch) -> Self {
        Self {
            rate_limits: patch.rate_limits.clone(),
            namespace_rules: patch.namespace_rules.clone().unwrap_or_default(),
            namespaces: patch
                .namespaces
                .as_ref()
                .map(|namespaces| {
                    namespaces
                        .iter()
                        .map(|(name, own)| {
                            (
                                name.clone(),
                                NamespaceDynamicConfig {
                                    page_tti_hours: own.page_tti_hours,
                                    rate_limits: own.rate_limits,
                                },
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
            page_tti_hours: patch.page_tti_hours,
            paged_miss_run_concurrency: patch.paged_miss_run_concurrency,
            background_scan_batch_size: match (
                patch.background_scan_batch_size,
                patch.page_gc_scan_batch_size,
            ) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            },
            background_delete_batch_size: match (
                patch.background_delete_batch_size,
                patch.page_gc_delete_batch_size,
            ) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            },
            background_io_max_mb_per_sec: patch.background_io_max_mb_per_sec,
            background_delete_max_per_sec: patch.background_delete_max_per_sec,
            async_eviction_high_watermark: patch.async_eviction_high_watermark,
            async_eviction_low_watermark: patch.async_eviction_low_watermark,
        }
    }

    pub fn from_config(config: &crate::WorkerConfig) -> Self {
        let (scan, delete) = config.maintenance_batch_limits();
        Self {
            rate_limits: Some(config.rate_limits.clone()),
            namespace_rules: config.namespace_rules.clone(),
            namespaces: Default::default(),
            page_tti_hours: Some(config.page_tti_hours),
            paged_miss_run_concurrency: Some(config.paged_miss_run_concurrency),
            background_scan_batch_size: Some(scan),
            background_delete_batch_size: Some(delete),
            background_io_max_mb_per_sec: Some(config.background_io_max_mb_per_sec),
            background_delete_max_per_sec: Some(config.background_delete_max_per_sec),
            async_eviction_high_watermark: Some(config.async_eviction_high_watermark),
            async_eviction_low_watermark: Some(config.async_eviction_low_watermark),
        }
    }
}

/// A complete override for one namespace. Omitted fields inherit worker defaults.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NamespaceDynamicConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limits: Option<crate::MetricLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_tti_hours: Option<u64>,
}
impl NamespaceDynamicConfig {
    pub fn validate(&self) -> Result<(), String> {
        if let Some(hours) = self.page_tti_hours {
            crate::config::checked_tti_ms(hours).map_err(|e| e.to_string())?;
        }
        if let Some(limits) = &self.rate_limits {
            limits.validate().map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}
impl WorkerDynamicConfig {
    pub fn settings_for(&self, namespace: &str) -> NamespaceDynamicConfig {
        let own = self.namespaces.get(namespace).cloned().unwrap_or_default();
        NamespaceDynamicConfig {
            rate_limits: own.rate_limits,
            page_tti_hours: own
                .page_tti_hours
                .or_else(|| {
                    crate::namespace_rules::resolve(&self.namespace_rules, None, namespace)
                        .page_tti_hours
                })
                .or(self.page_tti_hours),
        }
    }
    pub fn effective_rate_limits(&self, startup: &RateLimitPolicy) -> RateLimitPolicy {
        let mut policy = self.rate_limits.as_ref().unwrap_or(startup).clone();
        policy.namespace_rules = self.namespace_rules.clone();
        if self
            .namespace_rules
            .iter()
            .any(|r| r.config.rate_limits.is_some())
            || self
                .namespaces
                .values()
                .any(|config| config.rate_limits.is_some())
        {
            if !policy.enabled {
                policy.default = Default::default();
                policy.overrides.clear();
            }
            policy.enabled = true;
            for (name, config) in &self.namespaces {
                if let Some(limits) = config.rate_limits {
                    policy.overrides.insert(name.clone(), limits);
                }
            }
        }
        policy
    }
}

/// One public configuration document for both startup and live tuning.
pub struct WorkerConfigDocument {
    pub patch: crate::WorkerConfigPatch,
    pub tuning: WorkerDynamicConfig,
}
impl WorkerConfigDocument {
    pub fn parse(text: &str) -> Result<Self, String> {
        if text.len() > 65536 {
            return Err("configuration exceeds 64 KiB".into());
        }
        let patch = crate::WorkerConfigPatch::from_toml(text).map_err(|e| e.to_string())?;
        for (key, present) in [
            ("node_id", patch.node_id.is_some()),
            ("advertise_addr", patch.advertise_addr.is_some()),
        ] {
            if present {
                return Err(format!(
                    "{key} is node-local and must not be set in the shared Worker configuration"
                ));
            }
        }
        let bucket_secrets = patch.buckets.as_ref().is_some_and(|buckets| {
            buckets.iter().any(|b| {
                b.s3_access_key_id.is_some()
                    || b.s3_secret_access_key.is_some()
                    || b.s3_session_token.is_some()
                    || b.gcs_access_key_id.is_some()
                    || b.gcs_secret_access_key.is_some()
                    || b.azure_shared_key.is_some()
                    || b.credential_broker_url.is_some()
                    || b.credential_broker_request.is_some()
            })
        });
        if bucket_secrets
            || patch.s3_access_key_id.is_some()
            || patch.s3_secret_access_key.is_some()
            || patch.s3_session_token.is_some()
            || patch.gcs_access_key_id.is_some()
            || patch.gcs_secret_access_key.is_some()
            || patch.azure_shared_key.is_some()
            || patch.credential_broker_url.is_some()
            || patch.credential_broker_request.is_some()
        {
            return Err("credentials must be supplied through Secrets".into());
        }
        if patch.namespaces.as_ref().is_some_and(|namespaces| {
            namespaces.values().any(|own| {
                own.l2_page_size_bytes.is_some()
                    || own.l1_page_size_bytes.is_some()
                    || own.page_access_checkpoint_interval_minutes.is_some()
                    || own.page_gc_interval_minutes.is_some()
                    || own.paged_miss_run_concurrency.is_some()
            })
        }) {
            return Err("namespace settings only support page_tti_hours and rate_limits".into());
        }
        crate::namespace_rules::validate(patch.namespace_rules.as_deref().unwrap_or_default())
            .map_err(|e| e.to_string())?;
        let tuning = WorkerDynamicConfig::from_patch(&patch);
        Ok(Self { patch, tuning })
    }
}

pub const HOT_FIELDS: &[&str] = &[
    "page_tti_hours",
    "paged_miss_run_concurrency",
    "background_scan_batch_size",
    "background_delete_batch_size",
    "page_gc_scan_batch_size",
    "page_gc_delete_batch_size",
    "background_io_max_mb_per_sec",
    "background_delete_max_per_sec",
    "async_eviction_high_watermark",
    "async_eviction_low_watermark",
    "rate_limits",
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unified_toml_reuses_startup_parser_and_extracts_tuning() {
        let text = r#"
listen = "127.0.0.1:9001"
cache_dirs = ["/cache"]
paged_miss_run_concurrency = 2
[namespaces.a]
page_tti_hours = 1
rate_limits = { read_iops = { rate = 10 } }
"#;
        let document = WorkerConfigDocument::parse(text).unwrap();
        let legacy = crate::WorkerConfigPatch::from_toml(text).unwrap();
        assert_eq!(document.patch.listen, legacy.listen);
        let cfg =
            crate::WorkerConfig::resolve(document.patch, Default::default(), Default::default())
                .unwrap();
        assert_eq!(cfg.listen, "127.0.0.1:9001");
        assert_eq!(cfg.paged_miss_run_concurrency, 2);
        assert_eq!(
            cfg.rate_limits
                .limits_for(&crate::NamespaceId::named("a"))
                .read_iops
                .unwrap()
                .rate,
            10
        );
        assert_eq!(document.tuning.namespaces["a"].page_tti_hours, Some(1));
        assert_eq!(
            document.tuning.namespaces["a"]
                .rate_limits
                .unwrap()
                .read_iops
                .unwrap()
                .rate,
            10
        );
        assert!(WorkerConfigDocument::parse(r#"{"listen":"127.0.0.1:9001"}"#).is_err());
        assert!(WorkerConfigDocument::parse("").is_ok());
    }

    #[test]
    fn standalone_eviction_watermarks_require_a_valid_pair() {
        assert!(WorkerDynamicConfig::parse("").is_ok());
        for text in [
            "async_eviction_low_watermark = 0.7",
            "async_eviction_high_watermark = 0.95",
        ] {
            let partial = WorkerConfigDocument::parse(text).unwrap();
            assert!(partial.tuning.validate().is_err());
            assert_eq!(
                WorkerDynamicConfig::parse(text).unwrap_err(),
                "async eviction watermarks must be configured together"
            );
        }

        for (low, high) in [
            ("0.0", "0.9"),
            ("0.7", "1.0"),
            ("0.9", "0.8"),
            ("0.7", "0.7"),
            ("nan", "0.9"),
        ] {
            let text = format!(
                "async_eviction_low_watermark = {low}\nasync_eviction_high_watermark = {high}"
            );
            assert!(WorkerDynamicConfig::parse(&text)
                .unwrap_err()
                .contains("must satisfy 0 < low < high < 1"));
        }
        let tuning = WorkerDynamicConfig::parse(
            "async_eviction_low_watermark = 0.7\nasync_eviction_high_watermark = 0.95",
        )
        .unwrap();
        assert_eq!(tuning.async_eviction_low_watermark, Some(0.7));
        assert_eq!(tuning.async_eviction_high_watermark, Some(0.95));
    }

    #[test]
    fn namespace_configuration_count_is_shared() {
        use std::fmt::Write;

        let mut text = "[namespaces]\n".to_owned();
        for index in 0..4096 {
            writeln!(text, "n{index} = {{}}").unwrap();
        }
        let validate_startup = |text: &str| {
            crate::WorkerConfig::resolve(
                crate::WorkerConfigPatch::from_toml(text).unwrap(),
                Default::default(),
                Default::default(),
            )
        };
        assert!(validate_startup(&text).is_ok());
        assert!(WorkerDynamicConfig::parse(&text).is_ok());
        text.push_str("n4096 = {}\n");
        let startup = validate_startup(&text).unwrap_err().to_string();
        assert!(startup.contains("too many namespace configurations"));
        assert_eq!(WorkerDynamicConfig::parse(&text).unwrap_err(), startup);
    }

    #[test]
    fn watched_and_ordinary_config_share_effective_batch_and_watermark_bounds() {
        let text = "page_gc_scan_batch_size = 8
background_scan_batch_size = 64
page_gc_delete_batch_size = 32
background_delete_batch_size = 16
async_eviction_high_watermark = 0.95";
        let doc = WorkerConfigDocument::parse(text).unwrap();
        let resolved =
            crate::WorkerConfig::resolve(doc.patch, Default::default(), Default::default())
                .unwrap();
        assert_eq!(resolved.maintenance_batch_limits(), (8, 16));
        let tuning = WorkerDynamicConfig::from_config(&resolved);
        assert_eq!(tuning.background_scan_batch_size, Some(8));
        assert_eq!(tuning.background_delete_batch_size, Some(16));
        assert_eq!(tuning.async_eviction_high_watermark, Some(0.95));
        assert_eq!(
            tuning.async_eviction_low_watermark,
            Some(crate::WorkerConfig::default().async_eviction_low_watermark)
        );

        let doc = WorkerConfigDocument::parse("async_eviction_low_watermark = 0.95").unwrap();
        assert!(
            crate::WorkerConfig::resolve(doc.patch, Default::default(), Default::default())
                .is_err()
        );
    }

    #[test]
    fn watched_toml_restricts_credentials_but_accepts_bucket_addresses() {
        let public_bucket = "[[buckets]]\nname = 'bucket'\ncredentials_source = 'iam'";
        assert!(WorkerConfigDocument::parse(public_bucket).is_ok());
        for text in [
            "s3_access_key_id = 'id'\ns3_secret_access_key = 'key'\ns3_session_token = 'token'",
            "gcs_access_key_id = 'id'\ngcs_secret_access_key = 'key'",
            "azure_shared_key = 'key'",
            "credential_broker_url = 'https://broker.example'\ncredential_broker_request = { csp = 'aws' }",
            "[[buckets]]\nname = 'bucket'\ncredentials_source = 'aksk'\ns3_secret_access_key = 'key'",
        ] {
            assert!(crate::WorkerConfigPatch::from_toml(text).is_ok());
            assert!(WorkerConfigDocument::parse(text)
                .err()
                .unwrap()
                .contains("credentials must be supplied through Secrets"));
        }
        let env = crate::WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_BUCKETS").then(|| {
                r#"[{"name":"bucket","credentials_source":"aksk","s3_secret_access_key":"key"}]"#
                    .to_owned()
            })
        })
        .unwrap();
        assert_eq!(
            env.buckets.unwrap()[0]
                .s3_secret_access_key
                .as_ref()
                .unwrap()
                .expose(),
            "key"
        );
    }

    #[test]
    fn namespaces_and_rules_reject_worker_global_fields() {
        for field in [
            "l2_page_size_bytes",
            "l1_page_size_bytes",
            "page_access_checkpoint_interval_minutes",
            "page_gc_interval_minutes",
            "paged_miss_run_concurrency",
            "background_scan_batch_size",
            "background_delete_batch_size",
            "background_io_max_mb_per_sec",
            "background_delete_max_per_sec",
        ] {
            let exact = format!("[namespaces.a]\n{field} = 4096");
            let rule =
                format!("[[namespace_rules]]\npattern = 'prod-*'\nconfig = {{ {field} = 4096 }}");
            assert!(WorkerConfigDocument::parse(&exact).is_err(), "{field}");
            assert!(WorkerConfigDocument::parse(&rule).is_err(), "{field}");
            assert!(
                WorkerConfigDocument::parse(&format!("{field} = 4096")).is_ok(),
                "{field}"
            );
        }
    }

    #[test]
    fn unified_toml_rejects_node_identity_secrets_and_invalid_fields() {
        for field in [
            "node_id",
            "advertise_addr",
            "s3_access_key_id",
            "s3_secret_access_key",
            "credential_broker_url",
        ] {
            let text = format!("{field} = \"private-value\"\n");
            let error = WorkerConfigDocument::parse(&text)
                .err()
                .expect("must reject");
            assert!(!error.contains("private-value"));
        }
        for text in [
            "unknown = 1",
            "listen = 42",
            "page_tti_hours = 18446744073709551615",
            "paged_miss_run_concurrency = 0",
            "background_scan_batch_size = 0",
            "async_eviction_high_watermark = 1.0",
            "[[buckets]]\nname = 'x'\ncredentials_source = 'aksk'\ns3_secret_access_key = 'private-value'",
        ] { assert!(WorkerDynamicConfig::parse(text).is_err(), "{text}"); }
        for field in [
            "paged_miss_run_concurrency",
            "background_scan_batch_size",
            "background_delete_batch_size",
            "background_io_max_mb_per_sec",
            "background_delete_max_per_sec",
            "async_eviction_high_watermark",
            "async_eviction_low_watermark",
        ] {
            assert!(WorkerConfigDocument::parse(&format!("[namespaces.a]\n{field} = 1")).is_err());
        }
        let env = crate::WorkerConfigPatch {
            advertise_addr: Some("10.0.0.7".into()),
            node_id: Some("worker-7".into()),
            ..Default::default()
        };
        let cfg =
            crate::WorkerConfig::resolve(Default::default(), env, Default::default()).unwrap();
        assert_eq!(cfg.node_id.as_deref(), Some("worker-7"));
        assert!(cfg.advertise_addr.starts_with("10.0.0.7:"));
    }
}
