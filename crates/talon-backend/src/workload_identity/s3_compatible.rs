use super::*;

static NONCE: AtomicU64 = AtomicU64::new(0);

fn signature_nonce() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("talon-{nanos}-{}", NONCE.fetch_add(1, Ordering::Relaxed))
}

// --- Aliyun -----------------------------------------------------------------

/// ACK RRSA: `sts:AssumeRoleWithOIDC` (anonymous RPC-style form POST, JSON
/// response).
pub struct AliyunOidc {
    role_arn: String,
    provider_arn: String,
    token_file: PathBuf,
    session_name: String,
    endpoint: String,
    http: Arc<dyn HttpClient>,
}

impl AliyunOidc {
    pub(super) fn required_env(env: EnvFn<'_>) -> Option<(String, String, PathBuf)> {
        Some((
            env("ALIBABA_CLOUD_ROLE_ARN")?,
            env("ALIBABA_CLOUD_OIDC_PROVIDER_ARN")?,
            PathBuf::from(env("ALIBABA_CLOUD_OIDC_TOKEN_FILE")?),
        ))
    }

    /// Build from the env contract the ACK RRSA webhook injects.
    pub fn from_env(env: EnvFn<'_>, http: Arc<dyn HttpClient>) -> Option<Self> {
        let (role_arn, provider_arn, token_file) = Self::required_env(env)?;
        Some(Self {
            role_arn,
            provider_arn,
            token_file,
            session_name: env("ALIBABA_CLOUD_ROLE_SESSION_NAME")
                .unwrap_or_else(|| "talon".to_string()),
            endpoint: env("ALIBABA_CLOUD_STS_ENDPOINT")
                .map(|host| format!("https://{}", host.trim_start_matches("https://")))
                .unwrap_or_else(|| "https://sts.aliyuncs.com".to_string()),
            http,
        })
    }
}

#[async_trait]
impl CredentialsFetch for AliyunOidc {
    type Value = S3Credentials;

    async fn fetch(&self) -> Result<(S3Credentials, Option<SystemTime>), String> {
        let token = read_token(&self.token_file)?;
        let timestamp = format_iso8601_utc(SystemTime::now());
        let nonce = signature_nonce();
        let body = form_body(&[
            ("Action", "AssumeRoleWithOIDC"),
            ("Version", "2015-04-01"),
            ("Format", "JSON"),
            ("Timestamp", &timestamp),
            ("SignatureNonce", &nonce),
            ("RoleArn", &self.role_arn),
            ("OIDCProviderArn", &self.provider_arn),
            ("OIDCToken", &token),
            ("RoleSessionName", &self.session_name),
            ("DurationSeconds", "3600"),
        ]);
        let request = HttpRequest::with_body(
            Method::Post,
            self.endpoint.clone(),
            vec![(
                "content-type".to_string(),
                "application/x-www-form-urlencoded".to_string(),
            )],
            bytes::Bytes::from(body),
        );
        let response = self.http.execute(request).await?;
        if !response.is_success() {
            let code = json_error_code(&response.body, &["/Code"]);
            return Err(exchange_error(self.source(), response.status, code));
        }
        let value = json_body(&response.body)?;
        let credential = value
            .pointer("/Credentials")
            .ok_or("STS response is missing Credentials")?;
        let field = |name: &str| {
            credential
                .pointer(&format!("/{name}"))
                .and_then(|field| field.as_str())
                .map(str::to_string)
                .ok_or_else(|| format!("STS response is missing Credentials.{name}"))
        };
        let credentials = S3Credentials {
            access_key_id: field("AccessKeyId")?,
            secret_access_key: field("AccessKeySecret")?,
            session_token: Some(field("SecurityToken")?),
        };
        let expires_at = field("Expiration").ok().and_then(|t| parse_iso8601_utc(&t));
        Ok((credentials, expires_at))
    }

    fn source(&self) -> &'static str {
        "aliyun-oidc"
    }
}

// --- Tencent ----------------------------------------------------------------

/// TKE OIDC: `sts:AssumeRoleWithWebIdentity` (signature-exempt JSON POST with
/// `Authorization: SKIP`, mirroring the Tencent SDK's TKE provider).
pub struct TencentOidc {
    role_arn: String,
    provider_id: String,
    token_file: PathBuf,
    session_name: String,
    region: String,
    endpoint: String,
    http: Arc<dyn HttpClient>,
}

impl TencentOidc {
    pub(super) fn required_env(env: EnvFn<'_>) -> Option<(String, String, PathBuf)> {
        Some((
            env("TKE_ROLE_ARN")?,
            env("TKE_PROVIDER_ID")?,
            PathBuf::from(env("TKE_WEB_IDENTITY_TOKEN_FILE")?),
        ))
    }

    /// Build from the env contract the TKE OIDC webhook injects.
    pub fn from_env(env: EnvFn<'_>, http: Arc<dyn HttpClient>) -> Option<Self> {
        let (role_arn, provider_id, token_file) = Self::required_env(env)?;
        Some(Self {
            role_arn,
            provider_id,
            token_file,
            session_name: env("TKE_ROLE_SESSION_NAME").unwrap_or_else(|| "talon".to_string()),
            region: env("TKE_REGION")
                .or_else(|| env("TENCENTCLOUD_REGION"))
                .unwrap_or_else(|| "ap-guangzhou".to_string()),
            endpoint: env("TENCENTCLOUD_STS_ENDPOINT")
                .map(|host| format!("https://{}", host.trim_start_matches("https://")))
                .unwrap_or_else(|| "https://sts.tencentcloudapi.com".to_string()),
            http,
        })
    }
}

#[async_trait]
impl CredentialsFetch for TencentOidc {
    type Value = S3Credentials;

    async fn fetch(&self) -> Result<(S3Credentials, Option<SystemTime>), String> {
        let token = read_token(&self.token_file)?;
        let unix_now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let body = serde_json::json!({
            "ProviderId": self.provider_id,
            "WebIdentityToken": token,
            "RoleArn": self.role_arn,
            "RoleSessionName": self.session_name,
            "DurationSeconds": 3600,
        });
        let request = HttpRequest::with_body(
            Method::Post,
            self.endpoint.clone(),
            vec![
                ("content-type".to_string(), "application/json".to_string()),
                ("authorization".to_string(), "SKIP".to_string()),
                (
                    "x-tc-action".to_string(),
                    "AssumeRoleWithWebIdentity".to_string(),
                ),
                ("x-tc-version".to_string(), "2018-08-13".to_string()),
                ("x-tc-timestamp".to_string(), unix_now.to_string()),
                ("x-tc-region".to_string(), self.region.clone()),
            ],
            bytes::Bytes::from(body.to_string()),
        );
        let response = self.http.execute(request).await?;
        if !response.is_success() {
            let code = json_error_code(&response.body, &["/Response/Error/Code"]);
            return Err(exchange_error(self.source(), response.status, code));
        }
        let value = json_body(&response.body)?;
        if let Some(code) = value
            .pointer("/Response/Error/Code")
            .and_then(|code| code.as_str())
        {
            return Err(exchange_error(
                self.source(),
                response.status,
                Some(code.chars().take(64).collect()),
            ));
        }
        let field = |name: &str| {
            value
                .pointer(&format!("/Response/Credentials/{name}"))
                .and_then(|field| field.as_str())
                .map(str::to_string)
                .ok_or_else(|| format!("STS response is missing Credentials.{name}"))
        };
        let credentials = S3Credentials {
            access_key_id: field("TmpSecretId")?,
            secret_access_key: field("TmpSecretKey")?,
            session_token: Some(field("Token")?),
        };
        let expires_at = value
            .pointer("/Response/ExpiredTime")
            .and_then(|time| time.as_u64())
            .map(|seconds| UNIX_EPOCH + Duration::from_secs(seconds));
        Ok((credentials, expires_at))
    }

    fn source(&self) -> &'static str {
        "tencent-oidc"
    }
}

// --- Huawei -----------------------------------------------------------------

/// CCE agency: the node metadata service hands out temporary credentials for
/// the bound agency directly (`/openstack/latest/securitykey`).
pub struct HuaweiAgency {
    endpoint: String,
    http: Arc<dyn HttpClient>,
}

impl HuaweiAgency {
    /// Build against the standard metadata endpoint, honoring an override
    /// for tests and emulators.
    pub fn from_env(env: EnvFn<'_>, http: Arc<dyn HttpClient>) -> Self {
        Self {
            endpoint: env("HUAWEICLOUD_METADATA_ENDPOINT")
                .unwrap_or_else(|| "http://169.254.169.254".to_string()),
            http,
        }
    }
}

#[async_trait]
impl CredentialsFetch for HuaweiAgency {
    type Value = S3Credentials;

    async fn fetch(&self) -> Result<(S3Credentials, Option<SystemTime>), String> {
        let request = HttpRequest::new(
            Method::Get,
            format!("{}/openstack/latest/securitykey", self.endpoint),
            Vec::new(),
        );
        let response = self.http.execute(request).await?;
        if !response.is_success() {
            return Err(exchange_error(self.source(), response.status, None));
        }
        let value = json_body(&response.body)?;
        let field = |name: &str| {
            value
                .pointer(&format!("/credential/{name}"))
                .and_then(|field| field.as_str())
                .map(str::to_string)
                .ok_or_else(|| format!("metadata response is missing credential.{name}"))
        };
        let credentials = S3Credentials {
            access_key_id: field("access")?,
            secret_access_key: field("secret")?,
            session_token: Some(field("securitytoken")?),
        };
        let expires_at = field("expires_at").ok().and_then(|t| parse_iso8601_utc(&t));
        Ok((credentials, expires_at))
    }

    fn source(&self) -> &'static str {
        "huawei-agency"
    }
}
