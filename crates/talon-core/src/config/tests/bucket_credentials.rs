use super::*;

#[test]
fn bucket_toml_accepts_explicit_per_bucket_credentials() {
    let patch = WorkerConfigPatch::from_toml(
        r#"
backend = "tc"
s3_region = "ap-beijing"
s3_endpoint = "https://storage.example"
[[buckets]]
name = "static-bucket"
credentials_source = "aksk"
s3_access_key_id = "bucket-access"
s3_secret_access_key = "bucket-secret"
[[buckets]]
name = "iam-bucket"
credentials_source = "iam"
"#,
    )
    .unwrap();
    let cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
    let buckets = cfg.resolved_buckets().unwrap().unwrap();
    assert_eq!(buckets.len(), 2);
    assert_eq!(buckets[0].credentials_source, "aksk");
    assert_eq!(
        buckets[0].s3_access_key_id.as_deref(),
        Some("bucket-access")
    );
    assert_eq!(
        buckets[0].s3_secret_access_key.as_ref().unwrap().expose(),
        "bucket-secret"
    );
    assert_eq!(buckets[1].credentials_source, "iam");
    assert!(buckets[1].s3_access_key_id.is_none());
    assert!(buckets[1].s3_secret_access_key.is_none());
    assert!(buckets[1].s3_session_token.is_none());
    assert!(WorkerConfig::default()
        .resolved_buckets()
        .unwrap()
        .is_none());
}

#[test]
fn bucket_connection_defaults_inherit_without_overwriting_local_values() {
    let cfg = WorkerConfig {
        backend: Some("s3".into()),
        s3_region: Some("us-east-1".into()),
        s3_endpoint: Some("http://default-s3:9000".into()),
        s3_path_style: Some(true),
        buckets: Some(vec![
            BucketConfig {
                name: "inherited".into(),
                credentials_source: "iam".into(),
                ..Default::default()
            },
            BucketConfig {
                name: "overridden".into(),
                credentials_source: "iam".into(),
                s3_region: Some("us-west-2".into()),
                s3_endpoint: Some("http://local-s3:9001".into()),
                s3_path_style: Some(false),
                ..Default::default()
            },
        ]),
        ..Default::default()
    };
    let buckets = cfg.resolved_buckets().unwrap().unwrap();
    assert_eq!(buckets[0].s3_region.as_deref(), Some("us-east-1"));
    assert_eq!(
        buckets[0].s3_endpoint.as_deref(),
        Some("http://default-s3:9000")
    );
    assert_eq!(buckets[0].s3_path_style, Some(true));
    assert_eq!(buckets[1].s3_region.as_deref(), Some("us-west-2"));
    assert_eq!(
        buckets[1].s3_endpoint.as_deref(),
        Some("http://local-s3:9001")
    );
    assert_eq!(buckets[1].s3_path_style, Some(false));
    assert!(cfg.buckets.as_ref().unwrap()[0].s3_region.is_none());

    for (backend, defaults, overrides, field, expected) in [
        (
            "gcs",
            "gcs_endpoint = 'http://default-gcs'",
            "",
            "gcs_endpoint",
            "http://default-gcs",
        ),
        (
            "azure",
            "azure_account = 'default-account'",
            "",
            "azure_account",
            "default-account",
        ),
        (
            "azure",
            "azure_account = 'default-account'\nazure_endpoint = 'http://default-azure'",
            "azure_account = 'local-account'",
            "azure_account",
            "local-account",
        ),
    ] {
        let patch = WorkerConfigPatch::from_toml(&format!(
                "backend = '{backend}'\n{defaults}\n[[buckets]]\nname = 'bucket'\ncredentials_source = 'iam'\n{overrides}"
            )).unwrap();
        let cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
        let bucket = cfg.resolved_buckets().unwrap().unwrap().remove(0);
        let value = match field {
            "gcs_endpoint" => bucket.gcs_endpoint.as_deref(),
            _ => bucket.azure_account.as_deref(),
        };
        assert_eq!(value, Some(expected));
        if overrides.contains("local-account") {
            assert_eq!(
                bucket.azure_endpoint.as_deref(),
                Some("http://default-azure")
            );
        }
    }
}

#[test]
fn bucket_list_allows_empty_and_rejects_duplicates_and_unsafe_names() {
    let mut cfg = WorkerConfig {
        backend: Some("gcs".into()),
        buckets: Some(Vec::new()),
        ..Default::default()
    };
    assert!(cfg.validate().is_ok());
    assert!(cfg.resolved_buckets().unwrap().is_none());
    for name in [
        "", ".", "..", "a/b", "a\\b", "a?b", "a#b", "a%b", "a b", "a\nb", "a\0b",
    ] {
        cfg.buckets = Some(vec![BucketConfig {
            name: name.into(),
            credentials_source: "iam".into(),
            ..Default::default()
        }]);
        assert!(cfg.validate().is_err(), "accepted invalid bucket name");
    }
    cfg.backend = Some("azure".into());
    cfg.buckets = Some(vec![
        BucketConfig {
            name: "same-container".into(),
            credentials_source: "iam".into(),
            azure_account: Some("first-account".into()),
            ..Default::default()
        },
        BucketConfig {
            name: "same-container".into(),
            credentials_source: "iam".into(),
            azure_account: Some("second-account".into()),
            ..Default::default()
        },
    ]);
    assert!(cfg
        .resolved_buckets()
        .unwrap_err()
        .to_string()
        .contains("duplicate"));
}

#[test]
fn worker_broker_iam_validates_bucket_addressing_without_static_credentials() {
    let patch = WorkerConfigPatch::from_toml(
        r#"
backend = "tc"
s3_region = "ap-shanghai"
s3_endpoint = "https://storage.example"
s3_path_style = false

[broker]
broker_endpoint = "https://broker.example/exchange"
timeout_ms = 17
s3_region = "ap-beijing"
s3_path_style = true

[[buckets]]
name = "first"

[[buckets]]
name = "second"
credentials_source = "aksk"
s3_region = "ap-guangzhou"
s3_path_style = false
"#,
    )
    .unwrap();
    let mut cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
    let (_, buckets) = cfg.resolved_broker().unwrap();
    assert_eq!(buckets.len(), 2);
    assert_eq!(buckets[0].s3_region.as_deref(), Some("ap-beijing"));
    assert_eq!(
        buckets[0].s3_endpoint.as_deref(),
        Some("https://storage.example")
    );
    assert_eq!(buckets[0].s3_path_style, Some(true));
    assert_eq!(buckets[1].s3_region.as_deref(), Some("ap-guangzhou"));
    assert_eq!(buckets[1].s3_path_style, Some(false));
    assert_eq!(buckets[1].credentials_source, "aksk");

    let worker_region = cfg.s3_region.take();
    cfg.validate().unwrap();
    cfg.s3_region = worker_region;
    cfg.broker_origin.s3_region = None;
    let (defaults, _) = cfg.resolved_broker().unwrap();
    assert_eq!(defaults.s3_region.as_deref(), Some("ap-shanghai"));
    cfg.s3_region = None;
    assert!(cfg
        .resolved_broker()
        .unwrap_err()
        .to_string()
        .contains("s3_region"));
}

#[test]
fn broker_azure_origin_defaults_apply_only_to_iam_routes() {
    let patch = WorkerConfigPatch::from_toml(
        r#"
backend = "azure"
azure_account = "workeraccount"
azure_endpoint = "https://storage.example"

[broker]
broker_endpoint = "https://broker.example/exchange"
azure_account = "brokeraccount"

[[buckets]]
name = "first"
credentials_source = "iam"

[[buckets]]
name = "second"
credentials_source = "iam"
azure_account = "bucketaccount"
"#,
    )
    .unwrap();
    let cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
    let (_, buckets) = cfg.resolved_broker().unwrap();
    assert_eq!(buckets[0].azure_account.as_deref(), Some("brokeraccount"));
    assert_eq!(
        buckets[0].azure_endpoint.as_deref(),
        Some("https://storage.example")
    );
    assert_eq!(buckets[1].azure_account.as_deref(), Some("bucketaccount"));

    let buckets = cfg.resolved_buckets().unwrap().unwrap();
    assert_eq!(buckets[0].azure_account.as_deref(), Some("workeraccount"));
    assert_eq!(buckets[1].azure_account.as_deref(), Some("bucketaccount"));
}

#[test]
fn static_broker_timeout_toml_accepts_global_and_per_bucket_settings() {
    for prefix in ["", "[[buckets]]\nname = 'bucket'\n"] {
        let patch = WorkerConfigPatch::from_toml(&format!(
                "backend = 'gcs'\n{prefix}credentials_source = 'broker'\ncredential_broker_url = 'https://broker.example/'\ncredential_broker_request = {{ csp = 'gcp', credentialType = 'iam' }}\ncredential_broker_timeout_ms = 17"
            )).unwrap();
        WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
    }
}

#[test]
fn buckets_reject_all_top_level_credentials_without_inheriting_them() {
    for setting in [
        "credentials_source = 'iam'",
        "s3_access_key_id = 'global-access'",
        "s3_secret_access_key = 'global-secret'",
        "s3_session_token = 'global-session'",
        "gcs_access_key_id = 'global-access'",
        "gcs_secret_access_key = 'global-secret'",
        "azure_shared_key = 'global-secret'",
        "credential_broker_url = 'https://broker.example/global-secret'",
        "credential_broker_request = { token = 'global-secret' }",
        "credential_broker_timeout_ms = 17",
    ] {
        let patch = WorkerConfigPatch::from_toml(&format!(
            "backend = 'gcs'\n{setting}\n[[buckets]]\nname = 'bucket'\ncredentials_source = 'iam'"
        ))
        .unwrap();
        let error =
            WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap_err();
        assert!(error.to_string().contains("top-level"));
        assert!(!format!("{error:?}").contains("global-secret"));
    }
}

#[test]
fn bucket_sources_and_backend_credentials_are_required() {
    for source in ["", "auto", "static", "IAM", " aksk", "broker "] {
        let cfg = WorkerConfig {
            backend: Some("gcs".into()),
            buckets: Some(vec![BucketConfig {
                name: "bucket".into(),
                credentials_source: source.into(),
                ..Default::default()
            }]),
            ..Default::default()
        };
        assert!(cfg.validate().is_err(), "accepted noncanonical source");
    }
    for invalid in [
        "[[buckets]]\ncredentials_source = 'iam'",
        "[[buckets]]\nname = 'bucket'\ncredentials_source = 'iam'\nunknown = 'value'",
    ] {
        assert!(WorkerConfigPatch::from_toml(invalid).is_err());
    }
    for (backend, fields) in [
            ("gcs", ""),
            ("s3", "credentials_source = 'iam'"),
            ("azure", "credentials_source = 'iam'"),
            ("s3", "credentials_source = 'aksk'\ns3_region = 'us-east-1'"),
            ("s3", "credentials_source = 'aksk'\ns3_region = 'us-east-1'\ns3_access_key_id = 'access'\ns3_secret_access_key = ''"),
            ("gcs", "credentials_source = 'aksk'"),
            ("gcs", "credentials_source = 'aksk'\ngcs_access_key_id = 'access'"),
            ("azure", "credentials_source = 'aksk'\nazure_account = 'account'"),
            ("gcs", "credentials_source = 'broker'"),
            ("gcs", "credentials_source = 'broker'\ncredential_broker_url = 'https://broker.example/'"),
            ("gcs", "credentials_source = 'broker'\ncredential_broker_url = ''\ncredential_broker_request = {}"),
        ] {
            let patch = WorkerConfigPatch::from_toml(&format!(
                "backend = '{backend}'\n[[buckets]]\nname = 'bucket'\n{fields}"
            )).unwrap();
            assert!(WorkerConfig::resolve(patch, Default::default(), Default::default()).is_err());
        }
    for (backend, fields) in [
            ("gcs", "credentials_source = 'aksk'\ngcs_access_key_id = 'access'\ngcs_secret_access_key = 'secret'"),
            ("azure", "credentials_source = 'aksk'\nazure_account = 'account'\nazure_shared_key = 'key'"),
            ("gcs", "credentials_source = 'broker'\ncredential_broker_url = 'https://broker.example/'\ncredential_broker_request = { token = 'request' }"),
        ] {
            let patch = WorkerConfigPatch::from_toml(&format!(
                "backend = '{backend}'\n[[buckets]]\nname = 'bucket'\n{fields}"
            )).unwrap();
            WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
        }
}

#[test]
fn bucket_environment_replaces_the_entire_file_array() {
    let file = WorkerConfigPatch::from_toml(
        r#"
backend = "s3"
s3_region = "us-east-1"
[[buckets]]
name = "retained-name"
credentials_source = "aksk"
s3_access_key_id = "file-access"
s3_secret_access_key = "file-secret"
[[buckets]]
name = "removed-name"
credentials_source = "iam"
"#,
    )
    .unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| {
        (key == "TALON_WORKER_BUCKETS")
            .then(|| r#"[{"name":"retained-name","credentials_source":"iam"}]"#.into())
    })
    .unwrap();
    let cfg = WorkerConfig::resolve(file.clone(), env, Default::default()).unwrap();
    let buckets = cfg.resolved_buckets().unwrap().unwrap();
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0].name, "retained-name");
    assert_eq!(buckets[0].credentials_source, "iam");
    assert_eq!(buckets[0].s3_region.as_deref(), Some("us-east-1"));
    assert!(buckets[0].s3_access_key_id.is_none());
    assert!(buckets[0].s3_secret_access_key.is_none());

    let empty_env = WorkerConfigPatch::from_env_with(|_| None).unwrap();
    let cfg = WorkerConfig::resolve(file.clone(), empty_env, Default::default()).unwrap();
    assert_eq!(cfg.buckets.unwrap().len(), 2);
    let replace_with_empty = WorkerConfigPatch::from_env_with(|key| {
        (key == "TALON_WORKER_BUCKETS").then(|| "[]".into())
    })
    .unwrap();
    let cfg = WorkerConfig::resolve(file, replace_with_empty, Default::default()).unwrap();
    assert!(cfg.resolved_buckets().unwrap().is_none());
}

#[test]
fn bucket_debug_and_parse_errors_hide_secrets() {
    let bucket = BucketConfig {
        name: "bucket".into(),
        credentials_source: "iam".into(),
        s3_secret_access_key: Some("s3-secret-marker".to_string().into()),
        s3_session_token: Some("session-secret-marker".to_string().into()),
        gcs_secret_access_key: Some("gcs-secret-marker".to_string().into()),
        azure_shared_key: Some("azure-secret-marker".to_string().into()),
        credential_broker_url: Some("https://broker/secret-marker".to_string().into()),
        credential_broker_request: Some(
            serde_json::json!({"token": "request-secret-marker"}).into(),
        ),
        ..Default::default()
    };
    let cfg = WorkerConfig {
        buckets: Some(vec![bucket.clone()]),
        ..Default::default()
    };
    let patch = WorkerConfigPatch {
        buckets: Some(vec![bucket.clone()]),
        ..Default::default()
    };
    for debug in [
        format!("{bucket:?}"),
        format!("{cfg:?}"),
        format!("{patch:?}"),
    ] {
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("secret-marker"));
    }
    for input in [
        r#"[{"name":"bucket","credentials_source":"iam","s3_secret_access_key":"secret-marker"}"#,
        r#"[{"name":"bucket","credentials_source":"iam","s3_path_style":"secret-marker"}]"#,
        r#"[{"name":"bucket","credentials_source":"iam","secret-marker":"value"}]"#,
        r#"[{"name":"bucket","credentials_source":"iam","s3_secret_access_key":["secret-marker"]}]"#,
        "null",
        "",
    ] {
        let error = WorkerConfigPatch::from_env_with(|key| {
            (key == "TALON_WORKER_BUCKETS").then(|| input.into())
        })
        .unwrap_err();
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(rendered.contains("TALON_WORKER_BUCKETS"));
            assert!(rendered.contains("line"));
            assert!(rendered.contains("column"));
            assert!(!rendered.contains("secret-marker"));
        }
    }
}

#[test]
fn credential_toml_accepts_provider_secrets_and_broker_table() {
    for source in ["aksk", "iam", "broker"] {
        let patch = WorkerConfigPatch::from_toml(&format!(
            r#"
credentials_source = "{source}"
s3_access_key_id = "s3-access"
s3_secret_access_key = "s3-secret-marker"
s3_session_token = "session-secret-marker"
gcs_access_key_id = "gcs-access"
gcs_secret_access_key = "gcs-secret-marker"
azure_shared_key = "azure-secret-marker"
credential_broker_url = "https://broker.example/?token=url-secret-marker"
[credential_broker_request]
token = "request-secret-marker"
ttl = 300
scopes = ["read", "list"]
[credential_broker_request.context]
tenant = "example"
"#
        ))
        .unwrap();
        let patch_debug = format!("{patch:?}");
        let cfg = WorkerConfig::resolve(patch, Default::default(), Default::default()).unwrap();
        assert_eq!(cfg.credentials_source.as_deref(), Some(source));
        assert_eq!(cfg.s3_access_key_id.as_deref(), Some("s3-access"));
        assert_eq!(
            cfg.s3_secret_access_key.as_ref().unwrap().expose(),
            "s3-secret-marker"
        );
        assert_eq!(
            cfg.s3_session_token.as_ref().unwrap().expose(),
            "session-secret-marker"
        );
        assert_eq!(cfg.gcs_access_key_id.as_deref(), Some("gcs-access"));
        assert_eq!(
            cfg.gcs_secret_access_key.as_ref().unwrap().expose(),
            "gcs-secret-marker"
        );
        assert_eq!(
            cfg.azure_shared_key.as_ref().unwrap().expose(),
            "azure-secret-marker"
        );
        assert_eq!(
            cfg.credential_broker_url.as_ref().unwrap().expose(),
            "https://broker.example/?token=url-secret-marker"
        );
        assert_eq!(
            cfg.credential_broker_request.as_ref().unwrap().expose(),
            &serde_json::json!({
                "token": "request-secret-marker",
                "ttl": 300,
                "scopes": ["read", "list"],
                "context": {"tenant": "example"}
            })
        );
        let cfg_debug = format!("{cfg:?}");
        for debug in [&patch_debug, &cfg_debug] {
            assert!(debug.contains("[REDACTED]"));
            for secret in [
                "s3-secret-marker",
                "session-secret-marker",
                "gcs-secret-marker",
                "azure-secret-marker",
                "url-secret-marker",
                "request-secret-marker",
            ] {
                assert!(!debug.contains(secret), "debug exposed credentials");
            }
        }
    }
}

#[test]
fn broker_table_resolves_with_top_level_aliases_and_environment_overrides() {
    let file_url = "https://file-broker.example/exchange?token=private-marker";
    let env_url = "https://env-broker.example/exchange?token=private-marker";
    let env = WorkerConfigPatch::from_env_with(|key| match key {
        worker_env::CREDENTIAL_ENDPOINT => Some(env_url.to_owned()),
        worker_env::CREDENTIAL_BROKER_TIMEOUT_MS => Some("29".to_owned()),
        _ => None,
    })
    .unwrap();
    for input in [
            format!("credential_endpoint = '{file_url}'\ncredential_broker_timeout_ms = 17"),
            format!(
                "credential_endpoint = 'https://legacy-broker.example/exchange'\ncredential_broker_timeout_ms = 12\n[broker]\nbroker_endpoint = '{file_url}'\ntimeout_ms = 17"
            ),
        ] {
            let file = WorkerConfigPatch::from_toml(&input).unwrap();
            assert!(!format!("{file:?}").contains("private-marker"));
            let config = WorkerConfig::resolve(file.clone(), Default::default(), Default::default())
                .unwrap();
            assert_eq!(config.credential_endpoint.unwrap().expose(), file_url);
            assert_eq!(config.credential_broker_timeout_ms, Some(17));

            let config = WorkerConfig::resolve(file, env.clone(), Default::default()).unwrap();
            assert_eq!(config.credential_endpoint.as_ref().unwrap().expose(), env_url);
            assert_eq!(config.credential_broker_timeout_ms, Some(29));
            assert!(!format!("{config:?}").contains("private-marker"));
            assert!(serde_json::to_value(&config)
                .unwrap()
                .get("credential_endpoint")
                .is_none());
        }

    assert!(WorkerConfigPatch::from_toml(
        "[[broker]]\nbroker_endpoint = 'https://broker.example/'"
    )
    .is_err());
    let invalid = WorkerConfigPatch::from_toml(
        "[broker]\nbroker_endpoint = 'https://private-marker@broker.example/exchange'",
    )
    .unwrap();
    let error = WorkerConfig::resolve(invalid, Default::default(), Default::default())
        .unwrap_err()
        .to_string();
    assert!(error.contains("[broker].broker_endpoint"));
    assert!(!error.contains("private-marker"));
}

#[test]
fn credential_toml_errors_do_not_expose_source_or_values() {
    for invalid in [
        "s3_secret_access_key = \"syntax-secret-marker",
        "s3_secret_access_key = [\"type-secret-marker\"]",
        "block_size = \"type-secret-marker\"",
        "[credential_broker_request]\n\"key-secret-marker\" =",
    ] {
        let error = WorkerConfigPatch::from_toml(invalid).unwrap_err();
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(
                !rendered.contains("secret-marker"),
                "error exposed a secret"
            );
            assert!(!rendered.contains(invalid), "error exposed source");
            assert!(rendered.contains("bytes"), "error lost its source location");
        }
    }
}

#[test]
fn credential_env_overrides_toml_and_replaces_broker_request() {
    let file = WorkerConfigPatch::from_toml(
        r#"
credentials_source = "aksk"
s3_access_key_id = "file-s3-access"
s3_secret_access_key = "file-s3-secret"
s3_session_token = "file-session"
gcs_access_key_id = "file-gcs-access"
gcs_secret_access_key = "file-gcs-secret"
azure_shared_key = "file-azure-key"
credential_broker_url = "https://file-broker.example/"
[credential_broker_request]
file_only = "must-not-merge"
"#,
    )
    .unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| {
        Some(
            match key {
                "TALON_ORIGIN_CREDENTIALS_SOURCE" => "broker",
                "TALON_WORKER_S3_ACCESS_KEY_ID" => "env-s3-access",
                "TALON_WORKER_S3_SECRET_ACCESS_KEY" => "env-s3-secret",
                "TALON_WORKER_S3_SESSION_TOKEN" => "env-session",
                "TALON_WORKER_GCS_ACCESS_KEY_ID" => "env-gcs-access",
                "TALON_WORKER_GCS_SECRET_ACCESS_KEY" => "env-gcs-secret",
                "TALON_WORKER_AZURE_SHARED_KEY" => "env-azure-key",
                "TALON_CREDENTIAL_BROKER_URL" => "https://env-broker.example/",
                "TALON_CREDENTIAL_BROKER_REQUEST" => r#"{"token":"env-token"}"#,
                _ => return None,
            }
            .into(),
        )
    })
    .unwrap();
    let cfg = WorkerConfig::resolve(file, env, Default::default()).unwrap();
    assert_eq!(cfg.credentials_source.as_deref(), Some("broker"));
    assert_eq!(cfg.s3_access_key_id.as_deref(), Some("env-s3-access"));
    assert_eq!(
        cfg.s3_secret_access_key.as_ref().unwrap().expose(),
        "env-s3-secret"
    );
    assert_eq!(
        cfg.s3_session_token.as_ref().unwrap().expose(),
        "env-session"
    );
    assert_eq!(cfg.gcs_access_key_id.as_deref(), Some("env-gcs-access"));
    assert_eq!(
        cfg.gcs_secret_access_key.as_ref().unwrap().expose(),
        "env-gcs-secret"
    );
    assert_eq!(
        cfg.azure_shared_key.as_ref().unwrap().expose(),
        "env-azure-key"
    );
    assert_eq!(
        cfg.credential_broker_url.as_ref().unwrap().expose(),
        "https://env-broker.example/"
    );
    assert_eq!(
        cfg.credential_broker_request.as_ref().unwrap().expose(),
        &serde_json::json!({"token": "env-token"})
    );
    let debug = format!("{cfg:?}");
    for secret in [
        "env-s3-secret",
        "env-session",
        "env-gcs-secret",
        "env-azure-key",
        "https://env-broker.example/",
        "env-token",
    ] {
        assert!(!debug.contains(secret), "debug exposed an env secret");
    }
}

#[test]
fn credential_empty_env_preserves_toml_values() {
    let file = WorkerConfigPatch::from_toml(
        r#"
credentials_source = "aksk"
s3_access_key_id = "file-s3-access"
s3_secret_access_key = "file-s3-secret"
s3_session_token = "file-session"
gcs_access_key_id = "file-gcs-access"
gcs_secret_access_key = "file-gcs-secret"
azure_shared_key = "file-azure-key"
credential_broker_url = "https://file-broker.example/"
[credential_broker_request]
token = "file-token"
"#,
    )
    .unwrap();
    let env = WorkerConfigPatch::from_env_with(|key| {
        matches!(
            key,
            "TALON_ORIGIN_CREDENTIALS_SOURCE"
                | "TALON_WORKER_S3_ACCESS_KEY_ID"
                | "TALON_WORKER_S3_SECRET_ACCESS_KEY"
                | "TALON_WORKER_S3_SESSION_TOKEN"
                | "TALON_WORKER_GCS_ACCESS_KEY_ID"
                | "TALON_WORKER_GCS_SECRET_ACCESS_KEY"
                | "TALON_WORKER_AZURE_SHARED_KEY"
                | "TALON_CREDENTIAL_BROKER_URL"
                | "TALON_CREDENTIAL_BROKER_REQUEST"
        )
        .then(String::new)
    })
    .unwrap();
    let expected =
        WorkerConfig::resolve(file.clone(), Default::default(), Default::default()).unwrap();
    let cfg = WorkerConfig::resolve(file, env, Default::default()).unwrap();
    assert_eq!(cfg, expected);
}

#[test]
fn credential_broker_env_json_errors_hide_secret_values() {
    let error = WorkerConfigPatch::from_env_with(|key| {
        (key == "TALON_CREDENTIAL_BROKER_REQUEST")
            .then(|| r#"{"token":"json-secret-marker", "unterminated-secret-marker"#.into())
    })
    .unwrap_err();
    for rendered in [error.to_string(), format!("{error:?}")] {
        assert!(rendered.contains("TALON_CREDENTIAL_BROKER_REQUEST"));
        assert!(rendered.contains("line"));
        assert!(rendered.contains("column"));
        assert!(!rendered.contains("secret-marker"));
    }
}
