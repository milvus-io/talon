use super::*;

pub(super) struct AwsDefaultCredentials(
    pub(super) aws_config::default_provider::credentials::DefaultCredentialsChain,
);

#[async_trait]
impl CredentialsFetch for AwsDefaultCredentials {
    type Value = S3Credentials;

    async fn fetch(&self) -> Result<(S3Credentials, Option<SystemTime>), String> {
        use aws_credential_types::provider::ProvideCredentials;
        let credentials = self
            .0
            .provide_credentials()
            .await
            .map_err(|error| format!("AWS default credential chain: {error}"))?;
        let expires = credentials.expiry();
        Ok((
            S3Credentials {
                access_key_id: credentials.access_key_id().into(),
                secret_access_key: credentials.secret_access_key().into(),
                session_token: credentials.session_token().map(str::to_owned),
            },
            expires,
        ))
    }

    fn source(&self) -> &'static str {
        "aws-default"
    }
}

// --- AWS ------------------------------------------------------------------

/// EC2 instance profile: retrieve the attached role's temporary credentials
/// through IMDSv2. Each refresh obtains a new metadata token and rediscovers
/// the role, so replacing an instance profile does not pin the previous role.
pub struct AwsInstanceProfile {
    endpoint: String,
    http: Arc<dyn HttpClient>,
}

impl AwsInstanceProfile {
    /// Use the standard metadata endpoint or its explicit SDK-compatible
    /// override. Injected transports must not proxy or redirect metadata tokens.
    pub fn from_env(env: EnvFn<'_>, http: Arc<dyn HttpClient>) -> Result<Self, String> {
        if env("AWS_EC2_METADATA_DISABLED").is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            return Err("EC2 metadata is disabled by AWS_EC2_METADATA_DISABLED".into());
        }
        let url = metadata_origin(env("AWS_EC2_METADATA_SERVICE_ENDPOINT"))?;
        Ok(Self {
            endpoint: url.as_str().trim_end_matches('/').into(),
            http,
        })
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        headers: Vec<(String, String)>,
    ) -> Result<bytes::Bytes, String> {
        let response = self
            .http
            .execute(HttpRequest::new(
                method,
                format!("{}{path}", self.endpoint),
                headers,
            ))
            .await
            .map_err(|_| "EC2 metadata transport failed")?;
        if response.status != 200 {
            return Err(format!(
                "EC2 metadata returned HTTP status {}",
                response.status
            ));
        }
        Ok(response.body)
    }
}

#[async_trait]
impl CredentialsFetch for AwsInstanceProfile {
    type Value = S3Credentials;

    async fn fetch(&self) -> Result<(S3Credentials, Option<SystemTime>), String> {
        // IMDS is local to the instance. Bound the whole handshake, including
        // response bodies, rather than inheriting an origin transfer deadline.
        tokio::time::timeout(Duration::from_secs(5), async {
            let token = self
                .request(
                    Method::Put,
                    "/latest/api/token",
                    vec![(
                        "x-aws-ec2-metadata-token-ttl-seconds".into(),
                        "21600".into(),
                    )],
                )
                .await?;
            let token = std::str::from_utf8(&token).map_err(|_| "invalid EC2 metadata token")?;
            if token.trim().is_empty() || token.bytes().any(|b| b.is_ascii_control()) {
                return Err("invalid EC2 metadata token".into());
            }
            let headers = vec![("x-aws-ec2-metadata-token".into(), token.into())];
            let role = self
                .request(
                    Method::Get,
                    "/latest/meta-data/iam/security-credentials/",
                    headers.clone(),
                )
                .await?;
            let role = std::str::from_utf8(&role)
                .map_err(|_| "invalid EC2 instance role name")?
                .trim();
            // Dot-only segments would be normalized into another metadata path.
            if role.is_empty()
                || matches!(role, "." | "..")
                || !role.bytes().all(|b| {
                    b.is_ascii_alphanumeric()
                        || matches!(b, b'+' | b'=' | b',' | b'.' | b'@' | b'_' | b'-')
                })
            {
                return Err("missing or invalid EC2 instance role name".into());
            }
            let body = self
                .request(
                    Method::Get,
                    &format!("/latest/meta-data/iam/security-credentials/{role}"),
                    headers,
                )
                .await?;
            let value = json_body(&body)?;
            if value.get("Code").and_then(serde_json::Value::as_str) != Some("Success") {
                return Err("EC2 metadata reported credential acquisition failure".into());
            }
            let field = |name: &str| -> Result<&str, String> {
                value
                    .get(name)
                    .and_then(serde_json::Value::as_str)
                    .filter(|value| {
                        !value.trim().is_empty() && !value.bytes().any(|b| b.is_ascii_control())
                    })
                    .ok_or_else(|| format!("EC2 metadata missing or invalid {name}"))
            };
            let expiry = parse_iso8601_utc(field("Expiration")?)
                .ok_or("invalid EC2 credential expiration")?;
            if expiry <= SystemTime::now() {
                return Err("EC2 metadata credentials are expired".into());
            }
            Ok((
                S3Credentials {
                    access_key_id: field("AccessKeyId")?.into(),
                    secret_access_key: field("SecretAccessKey")?.into(),
                    session_token: Some(field("Token")?.into()),
                },
                Some(expiry),
            ))
        })
        .await
        .map_err(|_| "EC2 metadata request timed out")?
    }

    fn source(&self) -> &'static str {
        "aws-instance-profile"
    }
}

/// EKS IRSA: exchange the projected service-account token for temporary
/// credentials through `sts:AssumeRoleWithWebIdentity` (plain form POST,
/// unsigned, XML response).
pub struct AwsWebIdentity {
    role_arn: String,
    token_file: PathBuf,
    session_name: String,
    endpoint: String,
    http: Arc<dyn HttpClient>,
}

impl AwsWebIdentity {
    // Selection and construction must agree on what constitutes a complete
    // injected contract; optional settings do not make a provider available.
    pub(super) fn required_env(env: EnvFn<'_>) -> Option<(String, PathBuf)> {
        Some((
            env("AWS_ROLE_ARN")?,
            PathBuf::from(env("AWS_WEB_IDENTITY_TOKEN_FILE")?),
        ))
    }

    /// Build from the env contract the EKS pod-identity webhook injects.
    /// Returns `None` when the contract is absent.
    pub fn from_env(env: EnvFn<'_>, http: Arc<dyn HttpClient>) -> Option<Self> {
        let (role_arn, token_file) = Self::required_env(env)?;
        let region = env("AWS_REGION").or_else(|| env("AWS_DEFAULT_REGION"));
        // `regional` is what EKS injects; only an explicit `legacy` (or a
        // missing region) falls back to the global endpoint.
        let endpoint = match (region, env("AWS_STS_REGIONAL_ENDPOINTS").as_deref()) {
            (Some(region), mode) if mode != Some("legacy") => {
                format!("https://sts.{region}.amazonaws.com")
            }
            _ => "https://sts.amazonaws.com".to_string(),
        };
        Some(Self {
            role_arn,
            token_file,
            session_name: env("AWS_ROLE_SESSION_NAME").unwrap_or_else(|| "talon".to_string()),
            endpoint,
            http,
        })
    }
}

#[async_trait]
impl CredentialsFetch for AwsWebIdentity {
    type Value = S3Credentials;

    async fn fetch(&self) -> Result<(S3Credentials, Option<SystemTime>), String> {
        let token = read_token(&self.token_file)?;
        let body = form_body(&[
            ("Action", "AssumeRoleWithWebIdentity"),
            ("Version", "2011-06-15"),
            ("RoleArn", &self.role_arn),
            ("RoleSessionName", &self.session_name),
            ("WebIdentityToken", &token),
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
        let text = String::from_utf8_lossy(&response.body);
        if !response.is_success() {
            let code = crate::xml::element(&text, "Code").map(|code| code.to_string());
            return Err(exchange_error(self.source(), response.status, code));
        }
        let field = |tag: &str| {
            crate::xml::element(&text, tag)
                .map(crate::xml::unescape)
                .ok_or_else(|| format!("STS response is missing <{tag}>"))
        };
        let credentials = S3Credentials {
            access_key_id: field("AccessKeyId")?,
            secret_access_key: field("SecretAccessKey")?,
            session_token: Some(field("SessionToken")?),
        };
        let expires_at = field("Expiration").ok().and_then(|t| parse_iso8601_utc(&t));
        Ok((credentials, expires_at))
    }

    fn source(&self) -> &'static str {
        "aws-web-identity"
    }
}
