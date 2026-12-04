use super::*;

#[test]
fn fuse_public_schema_defaults_match_runtime_defaults() {
    let config = FuseConfig::default();
    let expected = [
        (
            "mountpoint",
            Some(config.mountpoint.to_str().unwrap().to_owned()),
        ),
        ("coordinator", Some(config.coordinator)),
        ("namespace_prefix", None),
        ("block_size", Some(config.block_size.to_string())),
        (
            "placement_ttl_ms",
            Some(config.placement_ttl_ms.to_string()),
        ),
        (
            "readahead_blocks",
            Some(config.readahead_blocks.to_string()),
        ),
    ];
    assert!(config.namespace_prefix.is_empty());
    for (key, default) in expected {
        let setting = FUSE_ENV_SCHEMA
            .iter()
            .find(|setting| setting.key == key)
            .unwrap();
        assert_eq!(setting.default, default.as_deref(), "{key}");
    }
}

#[test]
fn fuse_namespace_prefix_is_required() {
    let err = FuseConfig::resolve(Default::default(), Default::default(), Default::default())
        .unwrap_err();
    assert!(err.to_string().contains("namespace_prefix"));
}

#[test]
fn fuse_precedence_cli_over_env_over_file_over_default() {
    let file = FuseConfigPatch {
        mountpoint: Some(PathBuf::from("/file/mnt")),
        coordinator: Some("file-coord".into()),
        namespace_prefix: Some("s3/file-bucket".into()),
        block_size: Some(1 << 20),
        ..Default::default()
    };
    let env = FuseConfigPatch {
        coordinator: Some("env-coord".into()),
        readahead_blocks: Some(8),
        ..Default::default()
    };
    let cli = FuseConfigPatch {
        mountpoint: Some(PathBuf::from("/cli/mnt")),
        namespace_prefix: Some("az/cli-container/datasets".into()),
        ..Default::default()
    };
    let cfg = FuseConfig::resolve(file, env, cli).unwrap();
    assert_eq!(cfg.mountpoint, PathBuf::from("/cli/mnt")); // CLI wins
    assert_eq!(cfg.coordinator, "env-coord"); // env beats file
    assert_eq!(cfg.namespace_prefix, "az/cli-container/datasets"); // CLI wins
    assert_eq!(cfg.block_size, 1 << 20); // file beats default
    assert_eq!(cfg.readahead_blocks, 8); // env
    assert_eq!(cfg.placement_ttl_ms, FuseConfig::default().placement_ttl_ms);
    // default
}

#[test]
fn fuse_from_toml_parses_and_rejects_unknown() {
    let patch = FuseConfigPatch::from_toml(
        "mountpoint = \"/mnt/x\"\nnamespace_prefix = \"gcs/models/checkpoints\"\nreadahead_blocks = 16\nplacement_ttl_ms = 250\n",
    )
    .unwrap();
    assert_eq!(
        patch.mountpoint.as_deref(),
        Some(std::path::Path::new("/mnt/x"))
    );
    assert_eq!(patch.readahead_blocks, Some(16));
    assert_eq!(patch.placement_ttl_ms, Some(250));
    assert_eq!(
        patch.namespace_prefix.as_deref(),
        Some("gcs/models/checkpoints")
    );
    assert!(FuseConfigPatch::from_toml("nope = true").is_err());
}

#[test]
fn fuse_from_env_parses_typed_fields() {
    let map = |k: &str| match k {
        "TALON_FUSE_BLOCK_SIZE" => Some("1048576".to_string()),
        "TALON_FUSE_MOUNTPOINT" => Some("/mnt/talon".to_string()),
        "TALON_FUSE_NAMESPACE_PREFIX" => Some("az/container".to_string()),
        "TALON_FUSE_READAHEAD_BLOCKS" => Some("2".to_string()),
        _ => None,
    };
    let patch = FuseConfigPatch::from_env_with(map).unwrap();
    assert_eq!(patch.block_size, Some(1 << 20));
    assert_eq!(
        patch.mountpoint.as_deref(),
        Some(std::path::Path::new("/mnt/talon"))
    );
    assert_eq!(patch.readahead_blocks, Some(2));
    assert_eq!(patch.namespace_prefix.as_deref(), Some("az/container"));
    assert!(patch.coordinator.is_none());

    let bad = |k: &str| (k == "TALON_FUSE_PLACEMENT_TTL_MS").then(|| "NaN".to_string());
    assert!(FuseConfigPatch::from_env_with(bad).is_err());
}

#[test]
fn fuse_invalid_config_fails_fast() {
    let cli = FuseConfigPatch {
        namespace_prefix: Some("az/container".into()),
        block_size: Some(0),
        ..Default::default()
    };
    let err = FuseConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("block_size"));
}

#[test]
fn fuse_namespace_prefix_requires_backend_and_bucket() {
    for invalid in [
        "",
        "unknown/bucket",
        "azure/container",
        "s3",
        "gcs/",
        "//az/container",
        "s3/./key",
        "s3/../key",
        "s3/bucket/",
        "s3/bucket//dir",
        "s3/bucket/./dir",
        "s3/bucket/../dir",
        "s3/bucket/dir//",
        "s3/buck\0et/dir",
    ] {
        let cli = FuseConfigPatch {
            namespace_prefix: Some(invalid.into()),
            ..Default::default()
        };
        let err = FuseConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(
            err.to_string().contains("namespace_prefix"),
            "unexpected error for {invalid:?}: {err}"
        );
    }

    for valid in [
        "s3/bucket",
        "gcs/bucket/dir",
        "gcs/bucket/dir/",
        "az/container",
        "/az/container/prefix",
        "/az/container/prefix/",
    ] {
        let cli = FuseConfigPatch {
            namespace_prefix: Some(valid.into()),
            ..Default::default()
        };
        let cfg = FuseConfig::resolve(Default::default(), Default::default(), cli).unwrap();
        assert_eq!(cfg.namespace_prefix, valid);
    }

    let too_long = format!("s3/bucket/{}", "x".repeat(256));
    let cli = FuseConfigPatch {
        namespace_prefix: Some(too_long),
        ..Default::default()
    };
    let err = FuseConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("255"), "{err}");
}
