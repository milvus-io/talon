use super::*;

mod bucket_credentials;
mod fuse;

#[test]
fn ownership_gc_configuration_precedence_and_validation() {
    let file =
        WorkerConfigPatch::from_toml("ownership_gc_enabled = false\nownership_gc_replicas = 2\n")
            .unwrap();
    let env = WorkerConfigPatch::from_env_with(|name| match name {
        "TALON_WORKER_OWNERSHIP_GC_ENABLED" => Some("true".into()),
        "TALON_WORKER_OWNERSHIP_GC_REPLICAS" => Some("3".into()),
        _ => None,
    })
    .unwrap();
    let cfg = WorkerConfig::resolve(file, env, Default::default()).unwrap();
    assert!(cfg.ownership_gc_enabled);
    assert_eq!(cfg.ownership_gc_replicas, 3);
    assert!(WorkerConfig::default().ownership_gc_enabled);
    assert!(
        WorkerConfig::resolve(Default::default(), Default::default(), Default::default())
            .unwrap()
            .ownership_gc_enabled
    );
    let disabled = WorkerConfigPatch::from_toml("ownership_gc_enabled = false").unwrap();
    assert!(
        !WorkerConfig::resolve(disabled, Default::default(), Default::default())
            .unwrap()
            .ownership_gc_enabled
    );
    let env_disabled = WorkerConfigPatch::from_env_with(|name| match name {
        "TALON_WORKER_OWNERSHIP_GC_ENABLED" => Some("false".into()),
        _ => None,
    })
    .unwrap();
    let enabled = WorkerConfigPatch::from_toml("ownership_gc_enabled = true").unwrap();
    assert!(
        !WorkerConfig::resolve(enabled, env_disabled, Default::default())
            .unwrap()
            .ownership_gc_enabled
    );
    let patch = WorkerConfigPatch::from_toml("ownership_gc_replicas = 0").unwrap();
    assert!(WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err());
}

#[test]
fn reset_incompatible_cache_defaults_on_and_respects_precedence() {
    assert!(WorkerConfig::default().reset_incompatible_cache);
    assert!(
        WorkerConfig::resolve(Default::default(), Default::default(), Default::default())
            .unwrap()
            .reset_incompatible_cache
    );
    let file = WorkerConfigPatch::from_toml("reset_incompatible_cache = false").unwrap();
    assert!(
        !WorkerConfig::resolve(file.clone(), Default::default(), Default::default())
            .unwrap()
            .reset_incompatible_cache
    );
    let env = WorkerConfigPatch::from_env_with(|key| {
        (key == worker_env::RESET_INCOMPATIBLE_CACHE).then(|| "true".to_owned())
    })
    .unwrap();
    assert!(
        WorkerConfig::resolve(file.clone(), env.clone(), Default::default())
            .unwrap()
            .reset_incompatible_cache
    );
    let cli = WorkerConfigPatch {
        reset_incompatible_cache: Some(false),
        ..Default::default()
    };
    assert!(
        !WorkerConfig::resolve(file, env, cli)
            .unwrap()
            .reset_incompatible_cache
    );
    assert!(WorkerConfigPatch::from_env_with(|key| {
        (key == worker_env::RESET_INCOMPATIBLE_CACHE).then(|| "invalid".to_owned())
    })
    .is_err());
}

#[test]
fn worker_environment_schema_covers_every_patch_lookup() {
    use std::{cell::RefCell, collections::BTreeSet};
    let parsed = RefCell::new(BTreeSet::new());
    WorkerConfigPatch::from_env_with(|name| {
        parsed.borrow_mut().insert(name.to_owned());
        None
    })
    .unwrap();
    let documented: BTreeSet<_> = WORKER_ENV_SCHEMA
        .iter()
        .filter(|setting| setting.key != "(env only)")
        .map(|setting| setting.env.to_owned())
        .collect();
    assert_eq!(parsed.into_inner(), documented);
}

#[test]
fn env_schemas_are_wellformed() {
    // Each schema's env names are unique and use its component prefix,
    // except for shared origin credential and Broker settings.
    for (label, schema, prefix) in [
        ("worker", WORKER_ENV_SCHEMA, "TALON_WORKER_"),
        ("fuse", FUSE_ENV_SCHEMA, "TALON_FUSE_"),
    ] {
        let mut seen = std::collections::HashSet::new();
        for v in schema {
            assert!(
                v.env.starts_with(prefix)
                    || (label == "worker"
                        && [
                            worker_env::ORIGIN_CREDENTIALS_SOURCE,
                            worker_env::CREDENTIAL_BROKER_URL,
                            worker_env::CREDENTIAL_BROKER_REQUEST,
                            worker_env::CREDENTIAL_BROKER_TIMEOUT_MS,
                        ]
                        .contains(&v.env)),
                "{label}: {} lacks prefix {prefix} and is not an allowed global setting",
                v.env
            );
            assert!(seen.insert(v.env), "{label}: duplicate env {}", v.env);
            assert!(!v.help.is_empty(), "{label}: {} has empty help", v.env);
        }
    }
    // The parser reads exactly the worker/fuse names declared in the
    // schema; spot-check the constants used by the parser are present.
    for name in [
        worker_env::LISTEN,
        worker_env::AZURE_ACCOUNT,
        worker_env::AZURE_SAS,
        worker_env::CREDENTIAL_BROKER_TIMEOUT_MS,
    ] {
        assert!(
            WORKER_ENV_SCHEMA.iter().any(|v| v.env == name),
            "worker schema missing {name}"
        );
    }
    for name in [
        fuse_env::MOUNTPOINT,
        fuse_env::NAMESPACE_PREFIX,
        fuse_env::READAHEAD_BLOCKS,
    ] {
        assert!(
            FUSE_ENV_SCHEMA.iter().any(|v| v.env == name),
            "fuse schema missing {name}"
        );
    }
}

#[test]
fn worker_control_listener_and_tls_are_all_or_none() {
    let listener = WorkerConfigPatch {
        control_listen: Some("127.0.0.1:7002".into()),
        ..Default::default()
    };
    assert!(WorkerConfig::resolve(Default::default(), Default::default(), listener).is_err());

    let secure = WorkerConfigPatch {
        control_listen: Some("127.0.0.1:7002".into()),
        control_tls: Some(ControlTlsConfigPatch {
            ca_cert_path: Some("/tls/ca.pem".into()),
            cert_path: Some("/tls/worker.pem".into()),
            key_path: Some("/tls/worker-key.pem".into()),
            trust_domain: Some("cluster.example".into()),
        }),
        ..Default::default()
    };
    let config = WorkerConfig::resolve(Default::default(), Default::default(), secure).unwrap();
    assert_eq!(config.control_listen.as_deref(), Some("127.0.0.1:7002"));
    assert!(config.control_tls.is_some());
}

#[test]
fn worker_namespace_authorization_uses_its_stable_node_id() {
    let mut config = WorkerConfig::default();
    let target = "s3/data/models/v1".parse().unwrap();
    assert!(!config.authorizes_namespace(&target));

    config.node_id = Some("worker-a".into());
    config.namespace_policy = Some(
        ObjectNamespacePolicy::from_toml(
            "version = 1\n\
                 [[workers]]\n\
                 node_id = \"worker-a\"\n\
                 grants = [\"s3/data/models\"]\n",
        )
        .unwrap(),
    );
    assert!(config.authorizes_namespace(&target));
    assert!(!config.authorizes_namespace(&"s3/data/private".parse().unwrap()));
}

#[test]
fn worker_namespace_policy_path_parses_from_file_and_environment_layers() {
    let file =
        WorkerConfigPatch::from_toml("namespace_policy_path = \"/policy/file.toml\"\n").unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| {
        (key == "TALON_WORKER_NAMESPACE_POLICY_PATH").then(|| "/policy/env.toml".to_string())
    })
    .unwrap();
    let merged = env.merge(file);
    assert_eq!(
        merged.namespace_policy_path.as_deref(),
        Some(std::path::Path::new("/policy/env.toml"))
    );
}

#[test]
fn small_object_config_layers_and_geometry() {
    let defaults =
        WorkerConfig::resolve(Default::default(), Default::default(), Default::default()).unwrap();
    assert_eq!(defaults.small_object_threshold_bytes, 1 << 20);
    let disabled = WorkerConfig::resolve(
        WorkerConfigPatch::from_toml("small_object_threshold_bytes = 0").unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(disabled.small_object_threshold_bytes, 0);
    let file = WorkerConfigPatch::from_toml(
        "small_object_threshold_bytes = 131072\nsmall_object_segment_bytes = 4194304",
    )
    .unwrap();
    let enabled =
        WorkerConfig::resolve(file.clone(), Default::default(), Default::default()).unwrap();
    assert_eq!(enabled.small_object_threshold_bytes, 131072);
    assert_eq!(enabled.small_object_segment_bytes, 4194304);
    let env = WorkerConfigPatch::from_env_with(|key| match key {
        worker_env::SMALL_OBJECT_THRESHOLD_BYTES => Some("0".into()),
        worker_env::SMALL_OBJECT_SEGMENT_BYTES => Some("8388608".into()),
        _ => None,
    })
    .unwrap();
    let disabled = WorkerConfig::resolve(file, env, Default::default()).unwrap();
    assert_eq!(disabled.small_object_threshold_bytes, 0);
    assert_eq!(disabled.small_object_segment_bytes, 8388608);
    for patch in [
        WorkerConfigPatch {
            block_size: Some(1 << 20),
            capacity_bytes: Some(128 << 20),
            ..Default::default()
        },
        WorkerConfigPatch {
            small_object_threshold_bytes: Some(131072),
            small_object_segment_bytes: Some(131072),
            ..Default::default()
        },
        WorkerConfigPatch {
            small_object_threshold_bytes: Some(131072),
            small_object_segment_bytes: Some(2 << 30),
            ..Default::default()
        },
        WorkerConfigPatch {
            small_object_threshold_bytes: Some(1 << 20),
            l2_page_size_bytes: Some(4096),
            load_inflight_bytes: Some(4096),
            ..Default::default()
        },
    ] {
        assert!(WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err());
    }
}

#[test]
fn fd_cache_capacity_defaults_and_layers() {
    let defaults =
        WorkerConfig::resolve(Default::default(), Default::default(), Default::default()).unwrap();
    assert_eq!(defaults.whole_fd_cache_capacity, 1024);
    assert_eq!(defaults.page_fd_cache_capacity, 16384);
    let file =
        WorkerConfigPatch::from_toml("whole_fd_cache_capacity = 17\npage_fd_cache_capacity = 129")
            .unwrap();
    let from_file =
        WorkerConfig::resolve(file.clone(), Default::default(), Default::default()).unwrap();
    assert_eq!(from_file.whole_fd_cache_capacity, 17);
    assert_eq!(from_file.page_fd_cache_capacity, 129);
    let env = WorkerConfigPatch::from_env_with(|key| match key {
        worker_env::WHOLE_FD_CACHE_CAPACITY => Some("0".into()),
        worker_env::PAGE_FD_CACHE_CAPACITY => Some("257".into()),
        _ => None,
    })
    .unwrap();
    let from_env = WorkerConfig::resolve(file.clone(), env.clone(), Default::default()).unwrap();
    assert_eq!(from_env.whole_fd_cache_capacity, 0);
    assert_eq!(from_env.page_fd_cache_capacity, 257);
    let override_patch = WorkerConfigPatch {
        page_fd_cache_capacity: Some(0),
        ..Default::default()
    };
    let overridden = WorkerConfig::resolve(file, env, override_patch).unwrap();
    assert_eq!(overridden.whole_fd_cache_capacity, 0);
    assert_eq!(overridden.page_fd_cache_capacity, 0);
}

#[test]
fn fd_cache_capacity_rejects_invalid_values() {
    for key in [
        worker_env::WHOLE_FD_CACHE_CAPACITY,
        worker_env::PAGE_FD_CACHE_CAPACITY,
    ] {
        for value in ["-1", "abc", "18446744073709551616"] {
            assert!(
                WorkerConfigPatch::from_env_with(|name| {
                    (name == key).then(|| value.to_owned())
                })
                .is_err(),
                "{key}={value}"
            );
        }
    }
    for key in ["whole_fd_cache_capacity", "page_fd_cache_capacity"] {
        for value in ["-1", "1.5", "\"invalid\""] {
            assert!(WorkerConfigPatch::from_toml(&format!("{key} = {value}")).is_err());
        }
    }
}

#[test]
fn load_byte_budget_defaults_layers_and_validation() {
    assert_eq!(WorkerConfig::default().load_inflight_bytes, 1 << 30);
    let file = WorkerConfigPatch::from_toml("load_inflight_bytes = 536870912").unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| {
        (key == worker_env::LOAD_INFLIGHT_BYTES).then(|| "2147483648".into())
    })
    .unwrap();
    assert_eq!(
        WorkerConfig::resolve(file.clone(), Default::default(), Default::default())
            .unwrap()
            .load_inflight_bytes,
        512 << 20
    );
    assert_eq!(
        WorkerConfig::resolve(file, env, Default::default())
            .unwrap()
            .load_inflight_bytes,
        2 << 30
    );
    for budget in [0, (256 << 20) - 1, u64::MAX] {
        let cfg = WorkerConfig {
            load_inflight_bytes: budget,
            ..Default::default()
        };
        assert!(cfg
            .validate()
            .unwrap_err()
            .to_string()
            .contains("load_inflight_bytes"));
    }
    let mut cfg = WorkerConfig {
        small_object_threshold_bytes: 0,
        l2_page_size_bytes: 64 << 10,
        load_inflight_bytes: 64 << 10,
        ..Default::default()
    };
    cfg.validate().unwrap();
    cfg.load_inflight_bytes -= 1;
    assert!(cfg
        .validate()
        .unwrap_err()
        .to_string()
        .contains("load_inflight_bytes"));
}

#[test]
fn worker_schema_defaults_match_typed_worker_defaults() {
    let defaults = serde_json::to_value(WorkerConfig::default()).unwrap();
    for entry in WORKER_ENV_SCHEMA {
        if entry.key == "advertise_addr" {
            assert_eq!(entry.default, Some("<listen>"));
            continue;
        }
        let expected = match &defaults[entry.key] {
            serde_json::Value::String(value) => value.clone(),
            serde_json::Value::Array(paths) => paths
                .iter()
                .map(|path| path.as_str().unwrap())
                .collect::<Vec<_>>()
                .join(":"),
            serde_json::Value::Bool(value) => value.to_string(),
            serde_json::Value::Number(value) => value.to_string(),
            _ => continue,
        };
        assert_eq!(entry.default, Some(expected.as_str()), "{}", entry.key);
    }
    let default = |key| {
        WORKER_ENV_SCHEMA
            .iter()
            .find(|entry| entry.key == key)
            .unwrap()
            .default
    };
    assert_eq!(default("listen"), Some("127.0.0.1:7001"));
    assert_eq!(default("page_tti_hours"), Some("0"));
    assert_eq!(default("s3_region"), None);
    assert_eq!(
        default("broker.timeout_ms"),
        Some(crate::BROKER_REQUEST_TIMEOUT_MS.to_string().as_str())
    );
}

#[test]
fn defaults_are_valid() {
    WorkerConfig::default().validate().unwrap();
}

#[test]
fn connection_budget_layers_and_validation() {
    assert_eq!(
        WorkerConfig::default().data_plane_connections_per_thread,
        8192
    );
    let file = WorkerConfigPatch::from_toml("data_plane_connections_per_thread = 2048").unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| {
        (key == "TALON_WORKER_DATA_PLANE_CONNECTIONS_PER_THREAD").then(|| "4096".to_owned())
    })
    .unwrap();
    for (env, cli, expected) in [
        (
            WorkerConfigPatch::default(),
            WorkerConfigPatch::default(),
            2048,
        ),
        (env.clone(), WorkerConfigPatch::default(), 4096),
        (
            env,
            WorkerConfigPatch {
                data_plane_connections_per_thread: Some(16384),
                ..Default::default()
            },
            16384,
        ),
    ] {
        assert_eq!(
            WorkerConfig::resolve(file.clone(), env, cli)
                .unwrap()
                .data_plane_connections_per_thread,
            expected
        );
    }
    for value in [0, usize::MAX] {
        let config = WorkerConfig {
            data_plane_connections_per_thread: value,
            ..Default::default()
        };
        assert!(config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("data_plane_connections_per_thread"));
    }
    let error = WorkerConfigPatch::from_env_with(|key| {
        (key == "TALON_WORKER_DATA_PLANE_CONNECTIONS_PER_THREAD").then(|| "invalid".to_owned())
    })
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("TALON_WORKER_DATA_PLANE_CONNECTIONS_PER_THREAD"));
}

#[test]
fn precedence_cli_over_env_over_file_over_default() {
    // block_size only in file; coordinator in file+env; listen in all three.
    let file = WorkerConfigPatch {
        listen: Some("file:1".into()),
        coordinator: Some("file-coord".into()),
        block_size: Some(1 << 20),
        ..Default::default()
    };
    let env = WorkerConfigPatch {
        listen: Some("env:1".into()),
        coordinator: Some("env-coord".into()),
        ..Default::default()
    };
    let cli = WorkerConfigPatch {
        listen: Some("cli:1".into()),
        ..Default::default()
    };

    let cfg = WorkerConfig::resolve(file, env, cli).unwrap();
    assert_eq!(cfg.listen, "cli:1"); // CLI wins
    assert_eq!(cfg.coordinator, "env-coord"); // env beats file
    assert_eq!(cfg.block_size, 1 << 20); // file beats default
    assert_eq!(cfg.capacity_bytes, WorkerConfig::default().capacity_bytes); // default
}

#[test]
fn l1_config_respects_layer_precedence() {
    let file = WorkerConfigPatch {
        l1_capacity_bytes: Some(16 << 20),
        l1_page_size_bytes: Some(1 << 20),
        ..Default::default()
    };
    let env = WorkerConfigPatch {
        l1_capacity_bytes: Some(32 << 20),
        l1_page_size_bytes: Some(2 << 20),
        ..Default::default()
    };
    let cli = WorkerConfigPatch {
        l1_capacity_bytes: Some(64 << 20),
        ..Default::default()
    };

    let cfg = WorkerConfig::resolve(file, env, cli).unwrap();
    assert_eq!(cfg.l1_capacity_bytes, 64 << 20);
    assert_eq!(cfg.l1_page_size_bytes, 2 << 20);
}

#[test]
fn from_toml_parses_and_rejects_unknown() {
    let patch = WorkerConfigPatch::from_toml(
        "listen = \"0.0.0.0:9000\"\ncache_dirs = [\"/a\", \"/b\"]\n\
             l1_capacity_bytes = 67108864\nl1_page_size_bytes = 1048576\n\
             paged_miss_run_concurrency = 4\n",
    )
    .unwrap();
    assert_eq!(patch.listen.as_deref(), Some("0.0.0.0:9000"));
    assert_eq!(patch.cache_dirs.unwrap().len(), 2);
    assert_eq!(patch.l1_capacity_bytes, Some(64 << 20));
    assert_eq!(patch.l1_page_size_bytes, Some(1 << 20));
    assert_eq!(patch.paged_miss_run_concurrency, Some(4));
    assert!(WorkerConfigPatch::from_toml("bogus_key = 1").is_err());
}

#[test]
fn worker_backend_accepts_cloud_names() {
    for (selector, expected) in [
        (None, Backend::Azure),
        (Some("azure"), Backend::Azure),
        (Some("az"), Backend::Azure),
        (Some("blob"), Backend::Azure),
        (Some("s3"), Backend::S3),
        (Some("aws"), Backend::S3),
        (Some("ali"), Backend::Ali),
        (Some("oss"), Backend::Ali),
        (Some("tc"), Backend::Tc),
        (Some("cos"), Backend::Tc),
        (Some("gcs"), Backend::Gcs),
        (Some("gcp"), Backend::Gcs),
    ] {
        let cfg = WorkerConfig {
            backend: selector.map(str::to_owned),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_backend().unwrap(), expected);
    }
}

#[test]
fn from_env_parses_typed_fields() {
    let map = |k: &str| match k {
        "TALON_WORKER_BLOCK_SIZE" => Some("1048576".to_string()),
        "TALON_WORKER_CACHE_DIRS" => Some("/x:/y:/z".to_string()),
        "TALON_WORKER_ADMIN_LISTEN" => Some("0.0.0.0:9001".to_string()),
        "TALON_WORKER_HEARTBEAT_INTERVAL_MS" => Some("2500".to_string()),
        "TALON_WORKER_AZURE_ENDPOINT" => Some("http://toxiproxy:10000".to_string()),
        "TALON_WORKER_BACKEND_DELAY_MS" => Some("300".to_string()),
        "TALON_WORKER_BACKEND_JITTER_MS" => Some("50".to_string()),
        "TALON_WORKER_BACKEND_THROUGHPUT_BYTES" => Some("1048576".to_string()),
        "TALON_WORKER_L1_CAPACITY_BYTES" => Some("67108864".to_string()),
        "TALON_WORKER_L1_PAGE_SIZE_BYTES" => Some("1048576".to_string()),
        "TALON_WORKER_PAGED_MISS_RUN_CONCURRENCY" => Some("4".to_string()),
        "TALON_WORKER_BACKEND" => Some("s3".to_string()),
        "TALON_WORKER_S3_REGION" => Some("us-east-1".to_string()),
        "TALON_WORKER_S3_PATH_STYLE" => Some("true".to_string()),
        "TALON_WORKER_GCS_ENDPOINT" => Some("http://fake-gcs:4443".to_string()),
        _ => None,
    };
    let patch = WorkerConfigPatch::from_env_with(map).unwrap();
    assert_eq!(patch.block_size, Some(1 << 20));
    assert_eq!(patch.cache_dirs.as_ref().unwrap().len(), 3);
    assert_eq!(patch.admin_listen.as_deref(), Some("0.0.0.0:9001"));
    assert_eq!(patch.heartbeat_interval_ms, Some(2_500));
    assert_eq!(
        patch.azure_endpoint.as_deref(),
        Some("http://toxiproxy:10000")
    );
    assert_eq!(patch.backend_delay_ms, Some(300));
    assert_eq!(patch.backend_jitter_ms, Some(50));
    assert_eq!(patch.backend_throughput_bytes, Some(1 << 20));
    assert_eq!(patch.l1_capacity_bytes, Some(64 << 20));
    assert_eq!(patch.l1_page_size_bytes, Some(1 << 20));
    assert_eq!(patch.paged_miss_run_concurrency, Some(4));
    assert_eq!(patch.backend.as_deref(), Some("s3"));
    assert_eq!(patch.s3_region.as_deref(), Some("us-east-1"));
    assert_eq!(patch.s3_path_style, Some(true));
    assert_eq!(patch.gcs_endpoint.as_deref(), Some("http://fake-gcs:4443"));
    assert!(patch.listen.is_none());

    let bad = |k: &str| (k == "TALON_WORKER_BLOCK_SIZE").then(|| "notanum".to_string());
    assert!(WorkerConfigPatch::from_env_with(bad).is_err());

    // A non-numeric latency knob is a hard error, not silently ignored.
    let bad_delay = |k: &str| (k == "TALON_WORKER_BACKEND_DELAY_MS").then(|| "soon".to_string());
    assert!(WorkerConfigPatch::from_env_with(bad_delay).is_err());

    // An invalid bool for s3_path_style is a hard error too.
    let bad_bool = |k: &str| (k == "TALON_WORKER_S3_PATH_STYLE").then(|| "maybe".to_string());
    assert!(WorkerConfigPatch::from_env_with(bad_bool).is_err());
}

#[test]
fn background_config_layers_and_validation() {
    let patch: WorkerConfigPatch = toml::from_str("background_task_concurrency = 1\nbackground_io_concurrency = 2\nbackground_scan_batch_size = 64\nbackground_delete_batch_size = 4\nbackground_io_max_mb_per_sec = 16\nbackground_delete_max_per_sec = 50").unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| match key {
        "TALON_WORKER_BACKGROUND_IO_MAX_MB_PER_SEC" => Some("3".into()),
        "TALON_WORKER_BACKGROUND_DELETE_MAX_PER_SEC" => Some("7".into()),
        _ => None,
    })
    .unwrap();
    let c = WorkerConfig::resolve(patch, env, WorkerConfigPatch::default()).unwrap();
    assert_eq!(
        (
            c.background_task_concurrency,
            c.background_io_concurrency,
            c.background_scan_batch_size,
            c.background_delete_batch_size
        ),
        (1, 2, 64, 4)
    );
    assert_eq!(
        (
            c.background_io_max_mb_per_sec,
            c.background_delete_max_per_sec
        ),
        (3, 7)
    );
    for key in [
        "background_task_concurrency",
        "background_io_concurrency",
        "background_scan_batch_size",
        "background_delete_batch_size",
    ] {
        let patch = toml::from_str(&format!("{key} = 0")).unwrap();
        assert!(WorkerConfig::resolve(
            patch,
            WorkerConfigPatch::default(),
            WorkerConfigPatch::default()
        )
        .is_err());
    }
    let patch = WorkerConfigPatch {
        background_io_max_mb_per_sec: Some(u64::MAX),
        ..Default::default()
    };
    assert!(WorkerConfig::resolve(
        patch,
        WorkerConfigPatch::default(),
        WorkerConfigPatch::default()
    )
    .is_err());
}

#[test]
fn stale_head_limits_layer_and_validate() {
    let file = WorkerConfigPatch::from_toml(
        "stale_gc_head_max_per_sec = 200\nstale_gc_head_concurrency = 8",
    )
    .unwrap();
    assert_eq!(file.stale_gc_head_max_per_sec, Some(200));
    assert_eq!(file.stale_gc_head_concurrency, Some(8));
    let env = WorkerConfigPatch::from_env_with(|key| match key {
        "TALON_WORKER_STALE_GC_HEAD_MAX_PER_SEC" => Some("16".into()),
        "TALON_WORKER_STALE_GC_HEAD_CONCURRENCY" => Some("2".into()),
        _ => None,
    })
    .unwrap();
    let resolved = WorkerConfig::resolve(file.clone(), env.clone(), Default::default()).unwrap();
    assert_eq!(resolved.stale_gc_head_max_per_sec, 16);
    assert_eq!(resolved.stale_gc_head_concurrency, 2);
    let overridden = WorkerConfig::resolve(file.clone(), env, file).unwrap();
    assert_eq!(overridden.stale_gc_head_max_per_sec, 200);
    assert_eq!(overridden.stale_gc_head_concurrency, 8);
    let mut config = WorkerConfig {
        stale_gc_head_concurrency: 0,
        ..Default::default()
    };
    assert!(config.validate().is_err());
    config.stale_gc_head_concurrency = 4;
    config.stale_gc_head_max_per_sec = 0;
    assert!(config.validate().is_ok());
}

#[test]
fn stale_gc_config_layers() {
    let file = WorkerConfigPatch::from_toml("stale_gc_enabled = false").unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| {
        (key == "TALON_WORKER_STALE_GC_ENABLED").then(|| "true".into())
    })
    .unwrap();
    assert!(WorkerConfig::default().stale_gc_enabled);
    assert!(
        !WorkerConfig::resolve(file.clone(), Default::default(), Default::default())
            .unwrap()
            .stale_gc_enabled
    );
    assert!(
        WorkerConfig::resolve(file.clone(), env.clone(), Default::default())
            .unwrap()
            .stale_gc_enabled
    );
    assert!(
        !WorkerConfig::resolve(file.clone(), env, file)
            .unwrap()
            .stale_gc_enabled
    );
    assert!(WorkerConfigPatch::from_env_with(
        |key| (key == "TALON_WORKER_STALE_GC_ENABLED").then(|| "invalid".into())
    )
    .is_err());
}

#[test]
fn async_eviction_config_layers_and_validation() {
    let file = WorkerConfigPatch::from_toml(
        "async_eviction_enabled = true\nasync_eviction_high_watermark = 0.85\nasync_eviction_low_watermark = 0.75\nasync_eviction_check_interval_minutes = 30",
    ).unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| match key {
        "TALON_WORKER_ASYNC_EVICTION_ENABLED" => Some("false".into()),
        "TALON_WORKER_ASYNC_EVICTION_HIGH_WATERMARK" => Some("0.95".into()),
        "TALON_WORKER_ASYNC_EVICTION_LOW_WATERMARK" => Some("0.7".into()),
        "TALON_WORKER_ASYNC_EVICTION_CHECK_INTERVAL_MINUTES" => Some("1".into()),
        _ => None,
    })
    .unwrap();
    let c = WorkerConfig::resolve(file, env, Default::default()).unwrap();
    assert!(!c.async_eviction_enabled);
    assert_eq!(c.async_eviction_high_watermark, 0.95);
    assert_eq!(c.async_eviction_low_watermark, 0.7);
    assert_eq!(c.async_eviction_check_interval_minutes, 1);
    let d = WorkerConfig::default();
    assert!(d.async_eviction_enabled);
    assert_eq!(
        (
            d.async_eviction_high_watermark,
            d.async_eviction_low_watermark,
            d.async_eviction_check_interval_minutes
        ),
        (0.9, 0.8, 1)
    );
    for setting in [
        "async_eviction_high_watermark = 1.0",
        "async_eviction_high_watermark = nan",
        "async_eviction_high_watermark = inf",
        "async_eviction_low_watermark = nan",
        "async_eviction_low_watermark = 0.0",
        "async_eviction_low_watermark = -0.1",
        "async_eviction_low_watermark = 0.9",
        "async_eviction_low_watermark = 0.95",
        "async_eviction_check_interval_minutes = 0",
    ] {
        let patch = WorkerConfigPatch::from_toml(setting).unwrap();
        assert!(
            WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err(),
            "{setting}"
        );
    }
    let overflow = WorkerConfigPatch {
        async_eviction_check_interval_minutes: Some(u64::MAX),
        ..Default::default()
    };
    assert!(WorkerConfig::resolve(overflow, Default::default(), Default::default()).is_err());
    for key in [
        "TALON_WORKER_ASYNC_EVICTION_ENABLED",
        "TALON_WORKER_ASYNC_EVICTION_HIGH_WATERMARK",
        "TALON_WORKER_ASYNC_EVICTION_LOW_WATERMARK",
        "TALON_WORKER_ASYNC_EVICTION_CHECK_INTERVAL_MINUTES",
    ] {
        assert!(WorkerConfigPatch::from_env_with(|k| (k == key).then(|| "bad".into())).is_err());
    }
}

#[test]
fn page_tti_config_layers_and_validation() {
    let file = WorkerConfigPatch::from_toml(
        "l2_page_size_bytes = 1048576\npage_tti_hours = 2\npage_gc_scan_batch_size = 10\n",
    )
    .unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| match key {
        "TALON_WORKER_PAGE_TTI_HOURS" => Some("3".into()),
        "TALON_WORKER_PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES" => Some("2".into()),
        "TALON_WORKER_PAGE_GC_INTERVAL_MINUTES" => Some("15".into()),
        "TALON_WORKER_FILE_CLEANUP_INTERVAL_HOURS" => Some("4".into()),
        "TALON_WORKER_PAGE_GC_SCAN_BATCH_SIZE" => Some("100".into()),
        "TALON_WORKER_PAGE_GC_DELETE_BATCH_SIZE" => Some("5".into()),
        "TALON_WORKER_PAGE_GC_IO_CONCURRENCY" => Some("2".into()),
        _ => None,
    })
    .unwrap();
    let c = WorkerConfig::resolve(file, env, Default::default()).unwrap();
    assert_eq!(
        (
            c.page_tti_hours,
            c.page_access_checkpoint_interval_minutes,
            c.page_gc_interval_minutes
        ),
        (3, 2, 15)
    );
    assert_eq!(
        (
            c.page_gc_scan_batch_size,
            c.page_gc_delete_batch_size,
            c.page_gc_io_concurrency
        ),
        (100, 5, 2)
    );
    let small_tti = WorkerConfig::resolve(
        WorkerConfigPatch::from_toml(
            "page_tti_hours = 1\nl2_page_size_bytes = 0\nsmall_object_threshold_bytes = 1048576",
        )
        .unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    assert!(small_tti.small_object_threshold_bytes > 0);
    assert_eq!(small_tti.page_tti_hours, 1);
    assert_eq!(WorkerConfig::default().page_tti_hours, 0);
    assert_eq!(WorkerConfig::default().page_gc_interval_minutes, 10);
    assert_eq!(WorkerConfig::default().file_cleanup_interval_hours, 1);
    assert_eq!(c.file_cleanup_interval_hours, 4);
    let file = WorkerConfigPatch::from_toml("file_cleanup_interval_hours = 2\n").unwrap();
    assert_eq!(
        WorkerConfig::resolve(file, Default::default(), Default::default())
            .unwrap()
            .file_cleanup_interval_hours,
        2
    );
    for setting in [
        "page_tti_hours = 1\nsmall_object_threshold_bytes = 0",
        "page_gc_interval_minutes = 0",
        "file_cleanup_interval_hours = 0",
        "page_access_checkpoint_interval_minutes = 0",
        "page_gc_scan_batch_size = 0",
        "page_gc_delete_batch_size = 0",
        "page_gc_io_concurrency = 0",
        "l2_page_size_bytes = 1048576\npage_tti_hours = 1\npage_access_checkpoint_interval_minutes = 61",
    ] {
        let patch = WorkerConfigPatch::from_toml(setting).unwrap();
        assert!(
            WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err(),
            "{setting}"
        );
    }
    assert!(WorkerConfigPatch::from_env_with(
        |key| (key == "TALON_WORKER_PAGE_TTI_HOURS").then(|| "bad".into())
    )
    .is_err());
}

#[test]
fn maintenance_duration_units_and_overflow() {
    let config = WorkerConfig::resolve(
        WorkerConfigPatch::from_toml(
            "l2_page_size_bytes = 1048576\npage_tti_hours = 1\npage_access_checkpoint_interval_minutes = 60",
        ).unwrap(),
        Default::default(),
        Default::default(),
    ).unwrap();
    assert_eq!(config.page_access_checkpoint_interval_minutes, 60);
    for key in [
        "TALON_WORKER_PAGE_TTI_HOURS",
        "TALON_WORKER_PAGE_ACCESS_CHECKPOINT_INTERVAL_MINUTES",
        "TALON_WORKER_PAGE_GC_INTERVAL_MINUTES",
        "TALON_WORKER_FILE_CLEANUP_INTERVAL_HOURS",
        "TALON_WORKER_ASYNC_EVICTION_CHECK_INTERVAL_MINUTES",
    ] {
        let patch =
            WorkerConfigPatch::from_env_with(|k| (k == key).then(|| u64::MAX.to_string())).unwrap();
        let err = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap_err();
        assert!(err.to_string().contains("overflows"), "{key}: {err}");
    }
    for old_key in [
        "page_tti_ms",
        "page_access_checkpoint_interval_ms",
        "page_gc_interval_ms",
        "file_cleanup_interval_ms",
        "async_eviction_check_interval_secs",
    ] {
        assert!(WorkerConfigPatch::from_toml(&format!("{old_key} = 1")).is_err());
    }
}

#[test]
fn invalid_config_fails_fast() {
    let cli = WorkerConfigPatch {
        small_object_threshold_bytes: Some(0),
        capacity_bytes: Some(1),
        ..Default::default()
    };
    // capacity < block_size
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("capacity_bytes"));

    let cli = WorkerConfigPatch {
        heartbeat_interval_ms: Some(0),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("heartbeat_interval_ms"));

    let cli = WorkerConfigPatch {
        cluster_id: Some("x".repeat(MAX_STATUS_FIELD_BYTES + 1)),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("cluster_id"));

    let cli = WorkerConfigPatch {
        l1_capacity_bytes: Some(1024),
        l1_page_size_bytes: Some(2048),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("l1_page_size_bytes"));

    let cli = WorkerConfigPatch {
        l1_capacity_bytes: Some(1024),
        l1_page_size_bytes: Some(0),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("must be > 0"));

    let cli = WorkerConfigPatch {
        paged_miss_run_concurrency: Some(0),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("paged_miss_run_concurrency"));

    let cli = WorkerConfigPatch {
        block_size: Some(1024),
        small_object_threshold_bytes: Some(0),
        capacity_bytes: Some(1024),
        l1_capacity_bytes: Some(4096),
        l1_page_size_bytes: Some(2048),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("must be <= block_size"));

    let cli = WorkerConfigPatch {
        block_size: Some(1024),
        small_object_threshold_bytes: Some(0),
        capacity_bytes: Some(1024),
        l1_capacity_bytes: Some(4096),
        l1_page_size_bytes: Some(300),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("must be divisible"));
}

#[test]
fn paged_l2_page_size_is_validated_against_block_and_l1() {
    // A page larger than a block cannot be addressed.
    let cli = WorkerConfigPatch {
        block_size: Some(1024),
        small_object_threshold_bytes: Some(0),
        capacity_bytes: Some(1024),
        l2_page_size_bytes: Some(2048),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("l2_page_size_bytes"));

    // A block must divide evenly into pages.
    let cli = WorkerConfigPatch {
        block_size: Some(1024),
        small_object_threshold_bytes: Some(0),
        capacity_bytes: Some(1024),
        l2_page_size_bytes: Some(300),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("must be divisible"));

    // With both tiers on, the page sizes must agree.
    let cli = WorkerConfigPatch {
        block_size: Some(1024),
        small_object_threshold_bytes: Some(0),
        capacity_bytes: Some(1024),
        l1_capacity_bytes: Some(4096),
        l1_page_size_bytes: Some(512),
        l2_page_size_bytes: Some(256),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("must equal l2_page_size_bytes"));

    // Matching page sizes across both tiers is accepted.
    let cli = WorkerConfigPatch {
        block_size: Some(1024),
        small_object_threshold_bytes: Some(0),
        capacity_bytes: Some(1024),
        l1_capacity_bytes: Some(4096),
        l1_page_size_bytes: Some(256),
        l2_page_size_bytes: Some(256),
        ..Default::default()
    };
    let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
    assert_eq!(cfg.l2_page_size_bytes, 256);

    // Zero (the default) keeps whole-block L2 and imposes no constraints.
    let cfg =
        WorkerConfig::resolve(Default::default(), Default::default(), Default::default()).unwrap();
    assert_eq!(cfg.l2_page_size_bytes, 0);
}

#[test]
fn advertise_addr_defaults_to_listen_and_rejects_wildcard() {
    // Unset: advertise defaults to the resolved listen address.
    let cli = WorkerConfigPatch {
        listen: Some("10.0.0.5:7001".into()),
        ..Default::default()
    };
    let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
    assert_eq!(cfg.advertise_addr, "10.0.0.5:7001");

    // Kubernetes injects a bare Pod IP through the Downward API. It inherits
    // the data-plane port so the registered address remains dialable.
    let cli = WorkerConfigPatch {
        listen: Some("0.0.0.0:7101".into()),
        advertise_addr: Some("10.244.1.7".into()),
        ..Default::default()
    };
    let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
    assert_eq!(cfg.advertise_addr, "10.244.1.7:7101");

    let cli = WorkerConfigPatch {
        listen: Some("[::]:7201".into()),
        advertise_addr: Some("fd00::7".into()),
        ..Default::default()
    };
    let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
    assert_eq!(cfg.advertise_addr, "[fd00::7]:7201");

    // A wildcard bind can be used for `listen` as long as `advertise_addr`
    // is a routable address.
    let cli = WorkerConfigPatch {
        listen: Some("0.0.0.0:7001".into()),
        advertise_addr: Some("10.0.0.5:7001".into()),
        ..Default::default()
    };
    let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
    assert_eq!(cfg.advertise_addr, "10.0.0.5:7001");

    // A wildcard advertise address is rejected (unreachable by clients).
    let cli = WorkerConfigPatch {
        advertise_addr: Some("0.0.0.0:7001".into()),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("advertise_addr"));

    // Defaulting advertise from a wildcard `listen` is likewise rejected, so
    // an operator binding 0.0.0.0 without setting advertise fails fast.
    let cli = WorkerConfigPatch {
        listen: Some("0.0.0.0:7001".into()),
        ..Default::default()
    };
    let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
    assert!(err.to_string().contains("advertise_addr"));

    // Every spelling of the unspecified address is rejected, not just the
    // two string prefixes the old check matched (issue #167).
    for wildcard in [
        "[::]:7001",
        "[::0]:7001",
        "[0:0:0:0:0:0:0:0]:7001",
        "[0000:0000:0000:0000:0000:0000:0000:0000]:7001",
    ] {
        let cli = WorkerConfigPatch {
            advertise_addr: Some(wildcard.into()),
            ..Default::default()
        };
        let err = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap_err();
        assert!(
            err.to_string().contains("advertise_addr"),
            "{wildcard} must be rejected as a wildcard"
        );
    }

    // A routable IPv6 address and a hostname:port form are both accepted.
    for ok in ["[2001:db8::1]:7001", "worker-0.svc:7001"] {
        let cli = WorkerConfigPatch {
            advertise_addr: Some(ok.into()),
            ..Default::default()
        };
        let cfg = WorkerConfig::resolve(Default::default(), Default::default(), cli).unwrap();
        assert_eq!(cfg.advertise_addr, ok);
    }
}

#[test]
fn advertise_addr_from_env() {
    let map = |k: &str| match k {
        "TALON_WORKER_ADVERTISE_ADDR" => Some("worker-1.svc:7001".to_string()),
        _ => None,
    };
    let patch = WorkerConfigPatch::from_env_with(map).unwrap();
    assert_eq!(patch.advertise_addr.as_deref(), Some("worker-1.svc:7001"));
}

#[test]
fn worker_control_tls_composes_file_and_environment_layers() {
    let file = WorkerConfigPatch::from_toml(
        "control_listen = \"127.0.0.1:7002\"\n\
             [control_tls]\n\
             ca_cert_path = \"/tls/ca.pem\"\n\
             cert_path = \"/tls/file-cert.pem\"\n\
             key_path = \"/tls/key.pem\"\n\
             trust_domain = \"prod.example.com\"\n",
    )
    .unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| {
        (key == "TALON_WORKER_CONTROL_TLS_CERT_PATH").then(|| "/tls/env-cert.pem".to_string())
    })
    .unwrap();
    let config = WorkerConfig::resolve(file, env, WorkerConfigPatch::default()).unwrap();
    let tls = config.control_tls.expect("control TLS configured");
    assert_eq!(tls.ca_cert_path, PathBuf::from("/tls/ca.pem"));
    assert_eq!(tls.cert_path, PathBuf::from("/tls/env-cert.pem"));
    assert_eq!(tls.key_path, PathBuf::from("/tls/key.pem"));
    assert_eq!(tls.trust_domain, "prod.example.com");

    let partial = WorkerConfigPatch::from_env_with(|key| {
        (key == "TALON_WORKER_CONTROL_TLS_KEY_PATH").then(|| "/tls/key.pem".to_string())
    })
    .unwrap();
    let error = WorkerConfig::resolve(
        WorkerConfigPatch::default(),
        partial,
        WorkerConfigPatch::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("ca_cert_path"));
}
