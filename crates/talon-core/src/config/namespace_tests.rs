use super::*;
#[test]
fn reserved_namespace_names_fail_configuration_validation() {
    for name in ["worker_identity", ".worker.lock", ".paged-catalog"] {
        let mut cfg = WorkerConfig::default();
        cfg.namespaces
            .insert(name.into(), NamespaceCacheConfig::default());
        assert!(cfg.validate().unwrap_err().to_string().contains("reserved"));
    }
}

#[test]
fn namespaces_cannot_override_block_size() {
    for name in ["default", "analytics"] {
        let error =
            WorkerConfigPatch::from_toml(&format!("[namespaces.{name}]\nblock_size = 67108864\n"))
                .unwrap_err();
        assert!(error.to_string().contains("invalid config file"), "{error}");
    }
}

#[test]
fn namespace_overrides_inherit_and_validate_complete_geometry() {
    let cfg = WorkerConfig::default();
    let mut cfg = cfg;
    let patch = WorkerConfigPatch::from_toml(
        r#"
[namespaces.acme]
l2_page_size_bytes = 1048576
page_tti_hours = 2
[namespaces.default]
l2_page_size_bytes = 2097152
page_tti_hours = 4
"#,
    )
    .unwrap();
    cfg.namespaces = patch.namespaces.unwrap();
    cfg.validate().unwrap();
    let acme = cfg
        .for_namespace(&crate::NamespaceId::named("acme"))
        .unwrap();
    assert_eq!(acme.block_size, cfg.block_size);
    assert_eq!(acme.l2_page_size_bytes, 1048576);
    assert_eq!(acme.page_tti_hours, 2);
    assert_eq!(acme.capacity_bytes, cfg.capacity_bytes);
    assert_eq!(
        cfg.for_namespace(&crate::NamespaceId::Unattributed)
            .unwrap()
            .block_size,
        cfg.block_size
    );
    assert_eq!(
        cfg.for_namespace(&crate::NamespaceId::named("unknown"))
            .unwrap()
            .block_size,
        cfg.block_size
    );
    cfg.namespaces.get_mut("acme").unwrap().l2_page_size_bytes = Some(3);
    assert!(cfg.validate().is_err());
    cfg.namespaces.clear();
    cfg.namespaces
        .insert("../escape".into(), NamespaceCacheConfig::default());
    assert!(cfg.validate().is_err());
}
