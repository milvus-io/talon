use super::*;

// --- Azure ----------------------------------------------------------------------

const AZURE_STORAGE_RESOURCE: &str = "https://storage.azure.com/";
pub(super) const AZURE_IMDS_TIMEOUT: Duration = Duration::from_secs(30);

/// Azure VM managed identity: acquire an Azure Storage token from IMDS.
/// AZURE_CLIENT_ID selects a user-assigned identity; otherwise IMDS chooses
/// the VM's default identity (normally its system-assigned identity).
pub struct AzureManagedIdentity {
    endpoint: String,
    http: Arc<dyn HttpClient>,
}

impl AzureManagedIdentity {
    /// Build the VM metadata request, optionally using a controlled local
    /// endpoint override. Injected HTTP transports must bypass proxies/redirects.
    pub fn from_env(env: EnvFn<'_>, http: Arc<dyn HttpClient>) -> Result<Self, String> {
        let mut url = metadata_origin(env("TALON_AZURE_IMDS_ENDPOINT"))?;
        url.set_path("/metadata/identity/oauth2/token");
        url.query_pairs_mut()
            .append_pair("api-version", "2018-02-01")
            .append_pair("resource", AZURE_STORAGE_RESOURCE);
        if let Some(client_id) = env("AZURE_CLIENT_ID").filter(|value| !value.is_empty()) {
            if client_id
                .bytes()
                .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
            {
                return Err("invalid Azure managed identity client ID".into());
            }
            url.query_pairs_mut().append_pair("client_id", &client_id);
        }
        Ok(Self {
            endpoint: url.into(),
            http,
        })
    }
}

#[async_trait]
impl CredentialsFetch for AzureManagedIdentity {
    type Value = String;

    async fn fetch(&self) -> Result<(String, Option<SystemTime>), String> {
        let request = HttpRequest::new(
            Method::Get,
            self.endpoint.clone(),
            vec![("metadata".into(), "true".into())],
        );
        let response = tokio::time::timeout(AZURE_IMDS_TIMEOUT, self.http.execute(request))
            .await
            .map_err(|_| "Azure IMDS request timed out")?
            .map_err(|_| "Azure IMDS transport failed")?;
        if response.status != 200 {
            return Err(format!(
                "Azure IMDS returned HTTP status {}",
                response.status
            ));
        }
        let value = json_body(&response.body)?;
        let token = value
            .get("access_token")
            .and_then(serde_json::Value::as_str)
            .filter(|value| {
                !value.is_empty()
                    && !value
                        .bytes()
                        .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
            })
            .ok_or("Azure IMDS missing or invalid access_token")?;
        if !value
            .get("token_type")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|kind| kind.eq_ignore_ascii_case("Bearer"))
        {
            return Err("Azure IMDS token_type must be Bearer".into());
        }
        if value.get("resource").and_then(serde_json::Value::as_str) != Some(AZURE_STORAGE_RESOURCE)
        {
            return Err("Azure IMDS resource does not match Azure Storage".into());
        }
        // IMDS may return a cached token. Use its absolute expiry, not an
        // expires_in value measured from an earlier issuance time.
        let seconds = match value.get("expires_on") {
            Some(serde_json::Value::String(value)) => value.parse::<u64>().ok(),
            Some(value) => value.as_u64(),
            None => None,
        }
        .ok_or("Azure IMDS missing or invalid expires_on")?;
        let expiry = UNIX_EPOCH
            .checked_add(Duration::from_secs(seconds))
            .ok_or("Azure IMDS expires_on is out of range")?;
        if expiry <= SystemTime::now() {
            return Err("Azure IMDS token is expired".into());
        }
        Ok((token.into(), Some(expiry)))
    }

    fn source(&self) -> &'static str {
        "azure-managed-identity"
    }
}

/// AKS Workload Identity: exchange the projected federated token for an
/// Azure AD access token scoped to Azure Storage.
pub struct AzureWorkloadIdentity {
    client_id: String,
    token_url: String,
    token_file: PathBuf,
    http: Arc<dyn HttpClient>,
}

impl AzureWorkloadIdentity {
    /// Build from the env contract the AKS workload-identity webhook injects.
    pub fn from_env(env: EnvFn<'_>, http: Arc<dyn HttpClient>) -> Option<Self> {
        let tenant = env("AZURE_TENANT_ID")?;
        let authority = env("AZURE_AUTHORITY_HOST")
            .unwrap_or_else(|| "https://login.microsoftonline.com/".to_string());
        Some(Self {
            client_id: env("AZURE_CLIENT_ID")?,
            token_file: PathBuf::from(env("AZURE_FEDERATED_TOKEN_FILE")?),
            token_url: format!(
                "{}/{tenant}/oauth2/v2.0/token",
                authority.trim_end_matches('/')
            ),
            http,
        })
    }
}

#[async_trait]
impl CredentialsFetch for AzureWorkloadIdentity {
    type Value = String;

    async fn fetch(&self) -> Result<(String, Option<SystemTime>), String> {
        let assertion = read_token(&self.token_file)?;
        let body = form_body(&[
            ("client_id", &self.client_id),
            ("grant_type", "client_credentials"),
            ("scope", "https://storage.azure.com/.default"),
            (
                "client_assertion_type",
                "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
            ),
            ("client_assertion", &assertion),
        ]);
        let request = HttpRequest::with_body(
            Method::Post,
            self.token_url.clone(),
            vec![(
                "content-type".to_string(),
                "application/x-www-form-urlencoded".to_string(),
            )],
            bytes::Bytes::from(body),
        );
        let response = self.http.execute(request).await?;
        if !response.is_success() {
            let code = json_error_code(&response.body, &["/error"]);
            return Err(exchange_error(self.source(), response.status, code));
        }
        let value = json_body(&response.body)?;
        let token = value
            .pointer("/access_token")
            .and_then(|token| token.as_str())
            .ok_or("token response is missing access_token")?
            .to_string();
        let expires_at = value
            .pointer("/expires_in")
            .and_then(|seconds| seconds.as_u64())
            .map(|seconds| expires_in_seconds(SystemTime::now(), seconds));
        Ok((token, expires_at))
    }

    fn source(&self) -> &'static str {
        "azure-workload-identity"
    }
}
