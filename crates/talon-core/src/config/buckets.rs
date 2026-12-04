use super::*;

/// An explicit bucket/container origin; credentials never inherit from worker defaults.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BucketConfig {
    pub name: String,
    #[serde(default)]
    pub credentials_source: String,
    pub s3_region: Option<String>,
    pub s3_endpoint: Option<String>,
    pub s3_path_style: Option<bool>,
    #[serde(skip_serializing)]
    pub s3_access_key_id: Option<String>,
    #[serde(skip_serializing)]
    pub s3_secret_access_key: Option<Sensitive<String>>,
    #[serde(skip_serializing)]
    pub s3_session_token: Option<Sensitive<String>>,
    pub gcs_endpoint: Option<String>,
    #[serde(skip_serializing)]
    pub gcs_access_key_id: Option<String>,
    #[serde(skip_serializing)]
    pub gcs_secret_access_key: Option<Sensitive<String>>,
    pub azure_account: Option<String>,
    pub azure_endpoint: Option<String>,
    #[serde(skip_serializing)]
    pub azure_shared_key: Option<Sensitive<String>>,
    #[serde(skip_serializing)]
    pub credential_broker_url: Option<Sensitive<String>>,
    #[serde(skip_serializing)]
    pub credential_broker_request: Option<Sensitive<serde_json::Value>>,
    /// Per-attempt Broker timeout in milliseconds; omitted uses the default of 3000.
    pub credential_broker_timeout_ms: Option<u64>,
}

impl BucketConfig {
    /// Check a resolved record before constructing its backend or fetching credentials.
    pub fn validate(&self, backend: Backend) -> Result<()> {
        self.validate_config(backend, Some(&self.credentials_source))
    }

    /// Validate bucket addressing and timeout for the worker's Pod IAM route.
    pub fn validate_addressing(&self, backend: Backend) -> Result<()> {
        self.validate_config(backend, None)
    }

    pub(super) fn validate_config(
        &self,
        backend: Backend,
        credentials_source: Option<&str>,
    ) -> Result<()> {
        if self.credential_broker_timeout_ms == Some(0) {
            return Err(Error::Other(
                "credential_broker_timeout_ms must be positive".into(),
            ));
        }
        if self.name.is_empty()
            || matches!(self.name.as_str(), "." | "..")
            || !self
                .name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        {
            return Err(Error::Other(
                "bucket name must be a nonempty, safe bucket/container component".into(),
            ));
        }
        if credentials_source.is_some_and(|source| !matches!(source, "aksk" | "iam" | "broker")) {
            return Err(Error::Other(
                "bucket credentials_source must be aksk, iam, or broker".into(),
            ));
        }
        let require = |value: Option<&str>, field: &str| {
            if value.is_some_and(|value| !value.trim().is_empty()) {
                Ok(())
            } else {
                Err(Error::Other(format!("bucket requires nonempty {field}")))
            }
        };
        match backend {
            Backend::S3 | Backend::Ali | Backend::Tc => {
                require(self.s3_region.as_deref(), "s3_region")?;
                if backend.requires_s3_endpoint() {
                    require(self.s3_endpoint.as_deref(), "s3_endpoint")?;
                }
            }
            Backend::Azure => require(self.azure_account.as_deref(), "azure_account")?,
            Backend::Gcs => {}
        }
        match credentials_source {
            Some("aksk") => match backend {
                Backend::S3 | Backend::Ali | Backend::Tc => {
                    require(self.s3_access_key_id.as_deref(), "s3_access_key_id")?;
                    require(
                        self.s3_secret_access_key
                            .as_ref()
                            .map(|value| value.expose().as_str()),
                        "s3_secret_access_key",
                    )?;
                }
                Backend::Gcs => {
                    require(self.gcs_access_key_id.as_deref(), "gcs_access_key_id")?;
                    require(
                        self.gcs_secret_access_key
                            .as_ref()
                            .map(|value| value.expose().as_str()),
                        "gcs_secret_access_key",
                    )?;
                }
                Backend::Azure => require(
                    self.azure_shared_key
                        .as_ref()
                        .map(|value| value.expose().as_str()),
                    "azure_shared_key",
                )?,
            },
            Some("broker") => {
                require(
                    self.credential_broker_url
                        .as_ref()
                        .map(|value| value.expose().as_str()),
                    "credential_broker_url",
                )?;
                if self.credential_broker_request.is_none() {
                    return Err(Error::Other(
                        "bucket requires credential_broker_request".into(),
                    ));
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Worker-wide Broker settings from the `[broker]` table.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerConfig {
    /// Default Broker URL for requests without their own URL.
    pub broker_endpoint: Option<Sensitive<String>>,
    /// Per-attempt credential exchange timeout in milliseconds.
    pub timeout_ms: Option<u64>,
    pub s3_region: Option<String>,
    pub s3_endpoint: Option<String>,
    pub s3_path_style: Option<bool>,
    pub gcs_endpoint: Option<String>,
    pub azure_account: Option<String>,
    pub azure_endpoint: Option<String>,
}
