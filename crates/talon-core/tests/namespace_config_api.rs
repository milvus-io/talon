use talon_core::config::NamespaceCacheConfig;
use talon_core::dynamic_config::{NamespaceDynamicConfig, WorkerDynamicConfig};
use talon_core::namespace_rules::{self, NamespaceRule};
use talon_core::{Error, MetricLimits, NamespaceId, RateLimit, RateLimitPolicy, WorkerConfig};

#[test]
fn namespace_config_returns_validated_worker_config() {
    let namespace = NamespaceId::named("tenant");
    let mut config = WorkerConfig {
        backend: Some("s3".into()),
        buckets: Some(vec![talon_core::config::BucketConfig {
            name: "example".into(),
            credentials_source: "iam".into(),
            s3_region: Some("us-west-2".into()),
            ..Default::default()
        }]),
        ..Default::default()
    };
    config.namespaces.insert(
        "tenant".into(),
        NamespaceCacheConfig {
            l2_page_size_bytes: Some(4096),
            page_tti_hours: Some(1),
            page_access_checkpoint_interval_minutes: Some(45),
            page_gc_interval_minutes: Some(7),
            paged_miss_run_concurrency: Some(3),
            ..Default::default()
        },
    );
    let resolved: WorkerConfig = config.for_namespace(&namespace).unwrap();
    let cache = config.namespace_cache_config(&namespace).unwrap();
    assert_eq!(resolved.page_tti_hours, 1);
    assert_eq!(resolved.page_tti_hours, cache.page_tti_hours);
    assert_eq!(resolved.l2_page_size_bytes, cache.l2_page_size_bytes);
    assert_eq!(resolved.l1_page_size_bytes, cache.l1_page_size_bytes);
    assert_eq!(
        resolved.page_access_checkpoint_interval_minutes,
        cache.page_access_checkpoint_interval_minutes
    );
    assert_eq!(
        resolved.page_gc_interval_minutes,
        cache.page_gc_interval_minutes
    );
    assert_eq!(
        resolved.paged_miss_run_concurrency,
        cache.paged_miss_run_concurrency
    );
    assert_eq!(resolved.buckets, config.buckets);
    assert_eq!(resolved.rate_limits, config.rate_limits);
    assert_eq!(resolved.block_size, config.block_size);
    assert_eq!(resolved.capacity_bytes, config.capacity_bytes);
    assert!(resolved.namespaces.is_empty());

    config.credential_broker_timeout_ms = Some(42);
    assert!(config.has_legacy_credentials());
    assert!(matches!(
        config.for_namespace(&namespace),
        Err(Error::Other(message)) if message == "buckets cannot be combined with top-level credential fields"
    ));
    config.backend = Some("unknown-store".into());
    config.listen.clear();
    assert!(matches!(
        config.for_namespace(&namespace),
        Err(Error::Other(message)) if message == "unknown backend: unknown-store"
    ));
}

#[test]
fn public_namespace_rule_values_merge_by_field() {
    let limits = MetricLimits {
        read_iops: Some(RateLimit::new(10, 1.0).unwrap()),
        ..Default::default()
    };
    let rules: Vec<NamespaceRule> = vec![
        NamespaceRule {
            pattern: "prod-*".into(),
            config: NamespaceDynamicConfig {
                page_tti_hours: Some(2),
                rate_limits: Some(limits),
            },
        },
        NamespaceRule {
            pattern: "prod-east-*".into(),
            config: NamespaceDynamicConfig {
                page_tti_hours: Some(3),
                rate_limits: None,
            },
        },
    ];
    let exact = talon_core::NamespaceCacheConfig {
        l2_page_size_bytes: Some(1024),
        rate_limits: Some(MetricLimits::default()),
        ..Default::default()
    };
    namespace_rules::validate(&[]).unwrap();
    let name = "prod-east-api";
    let resolved = namespace_rules::resolve(&rules, Some(&exact), name);
    assert_eq!(resolved.page_tti_hours, Some(3));
    assert_eq!(resolved.rate_limits, exact.rate_limits);
    assert_eq!(resolved.l2_page_size_bytes, exact.l2_page_size_bytes);

    let policy = RateLimitPolicy {
        enabled: true,
        namespace_rules: rules.clone(),
        ..Default::default()
    };
    assert_eq!(policy.limits_for(&NamespaceId::named(name)), limits);
    let tuning = WorkerDynamicConfig {
        namespace_rules: rules.clone(),
        ..Default::default()
    };
    let mut updated = tuning.effective_rate_limits(&Default::default());
    assert_eq!(updated.namespace_rules, rules);
    updated.namespace_rules[0].config.page_tti_hours = Some(4);
    updated.namespace_rules.pop();
    assert_ne!(updated, policy);
    assert!(updated.same_limits(&policy));
    updated.namespace_rules[0].config.rate_limits = Some(MetricLimits::default());
    assert!(!updated.same_limits(&policy));
}
