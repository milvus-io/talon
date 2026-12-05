use super::*;

pub(super) struct GcpDefaultCredentials {
    pub(super) credentials: google_cloud_auth::credentials::AccessTokenCredentials,
    pub(super) current: RwLock<Arc<String>>,
    pub(super) observer: Arc<dyn CredentialsObserver>,
}

#[async_trait]
impl ProvideBearerToken for GcpDefaultCredentials {
    fn current(&self) -> Option<Arc<String>> {
        Some(Arc::clone(&self.current.read().unwrap()))
    }

    async fn prepare(&self) -> Result<(), String> {
        // The SDK caches and refreshes ADC tokens, but does not expose their
        // expiration. Await its cache instead of adding a second timed cache.
        let result =
            tokio::time::timeout(Duration::from_secs(30), self.credentials.access_token()).await;
        let token = match result {
            Ok(Ok(token))
                if !token.token.is_empty()
                    && !token
                        .token
                        .bytes()
                        .any(|b| b.is_ascii_whitespace() || b.is_ascii_control()) =>
            {
                token.token
            }
            _ => {
                self.observer.refresh_failed();
                return Err(
                    "GCP ADC token acquisition failed (credential details suppressed)".into(),
                );
            }
        };
        let changed = {
            let mut current = self.current.write().unwrap();
            if current.as_str() == token {
                false
            } else {
                *current = Arc::new(token);
                true
            }
        };
        if changed {
            self.observer.refresh_succeeded(None);
        }
        Ok(())
    }
}

// --- GCP ----------------------------------------------------------------------

/// GKE Workload Identity: the metadata server mints OAuth2 access tokens for
/// the pod's bound service account; GCS accepts them as `Bearer`.
pub struct GcpMetadataToken {
    endpoint: String,
    http: Arc<dyn HttpClient>,
}

impl GcpMetadataToken {
    /// Build against the GKE metadata server, honoring the standard
    /// `GCE_METADATA_HOST` override.
    pub fn from_env(env: EnvFn<'_>, http: Arc<dyn HttpClient>) -> Self {
        let host =
            env("GCE_METADATA_HOST").unwrap_or_else(|| "metadata.google.internal".to_string());
        Self {
            endpoint: format!(
                "http://{host}/computeMetadata/v1/instance/service-accounts/default/token"
            ),
            http,
        }
    }
}

#[async_trait]
impl CredentialsFetch for GcpMetadataToken {
    type Value = String;

    async fn fetch(&self) -> Result<(String, Option<SystemTime>), String> {
        let request = HttpRequest::new(
            Method::Get,
            self.endpoint.clone(),
            vec![("metadata-flavor".to_string(), "Google".to_string())],
        );
        let response = self.http.execute(request).await?;
        if !response.is_success() {
            return Err(exchange_error(self.source(), response.status, None));
        }
        let value = json_body(&response.body)?;
        let token = value
            .pointer("/access_token")
            .and_then(|token| token.as_str())
            .ok_or("metadata response is missing access_token")?
            .to_string();
        let expires_at = value
            .pointer("/expires_in")
            .and_then(|seconds| seconds.as_u64())
            .map(|seconds| expires_in_seconds(SystemTime::now(), seconds));
        Ok((token, expires_at))
    }

    fn source(&self) -> &'static str {
        "gcp-metadata"
    }
}
