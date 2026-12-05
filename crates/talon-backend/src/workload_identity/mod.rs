//! Cloud workload-identity and EC2 instance-profile credential acquisition.
//!
//! Each cloud's Kubernetes platform hands a pod an identity instead of a
//! static key: EKS IRSA and its analogues inject a token file plus role
//! coordinates through env variables, and GKE/CCE expose a metadata endpoint.
//! Explicit providers use documented HTTP exchanges. The `iam` mode delegates
//! AWS/GCP discovery to their SDK default chains and selects Azure workload
//! identity or managed identity using the same token-file rule as milvus-storage.
//!
//! Verification status: the AWS contract is confirmed against a live EKS
//! deployment; Aliyun, Tencent, and Huawei mirror the contracts used by the
//! Milvus object-storage providers and remain to be validated against live
//! clusters. Fetch errors carry the HTTP status and a bounded provider error
//! code, never token or key material.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

use crate::broker::{self, BrokerConfig, BrokerCredentials, BrokerFetch};
use crate::credentials::{
    CredentialsFetch, CredentialsObserver, ProvideBearerToken, ProvideS3Credentials, RefreshPolicy,
    RefreshingCredentials, S3Credentials, StaticS3Credentials,
};
use crate::gcs::GcpBearerToken;
use crate::http::{HttpClient, HttpRequest, Method};

mod aws;
mod azure;
mod exchange;
mod gcp;
mod s3_compatible;
#[cfg(test)]
mod tests;

pub use aws::{AwsInstanceProfile, AwsWebIdentity};
pub use azure::{AzureManagedIdentity, AzureWorkloadIdentity};
pub use gcp::GcpMetadataToken;
pub use s3_compatible::{AliyunOidc, HuaweiAgency, TencentOidc};

use aws::AwsDefaultCredentials;
use azure::AZURE_IMDS_TIMEOUT;
pub(crate) use exchange::parse_iso8601_utc;
use exchange::{
    exchange_error, expires_in_seconds, form_body, format_iso8601_utc, json_body, json_error_code,
    metadata_http, metadata_origin, read_token,
};
use gcp::GcpDefaultCredentials;

/// Environment lookup used by source resolution, injectable for tests.
pub type EnvFn<'a> = &'a (dyn Fn(&str) -> Option<String> + Sync);

pub(crate) fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

// --- Source resolution ----------------------------------------------------------

/// Per-origin credential selection and optional explicit broker settings.
/// IAM providers continue to discover credentials from the process environment.
#[derive(Clone, Default)]
pub struct CredentialOptions {
    pub source: Option<String>,
    pub broker: Option<BrokerConfig>,
    /// Region for the AWS SDK credential chain; when absent, use SDK discovery.
    pub s3_region: Option<String>,
}

impl From<Option<&str>> for CredentialOptions {
    fn from(source: Option<&str>) -> Self {
        Self {
            source: source.map(str::to_owned),
            ..Self::default()
        }
    }
}

/// Credential acquisition modes. Token formats (Bearer/SAS) are provider
/// outputs, not additional modes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CredentialMode {
    AkSk,
    Iam,
    Broker,
}

impl CredentialMode {
    /// Infer an omitted mode from key configuration. Historical source names
    /// remain aliases; all selection passes through the same three modes.
    pub fn select(selector: Option<&str>, has_aksk: bool) -> Result<Self, String> {
        match selector {
            None | Some("auto") => Ok(if has_aksk { Self::AkSk } else { Self::Iam }),
            Some("aksk" | "static") => Ok(Self::AkSk),
            Some(
                "iam"
                | "aws-instance-profile"
                | "aws-web-identity"
                | "aliyun-oidc"
                | "tencent-oidc"
                | "huawei-agency"
                | "gcp-metadata"
                | "azure-managed-identity"
                | "azure-workload-identity",
            ) => Ok(Self::Iam),
            Some("broker") => Ok(Self::Broker),
            Some(other) => Err(format!(
                "unknown credentials source {other:?}; expected aksk, iam, or broker"
            )),
        }
    }
}

/// Resolved S3 signing credentials and their concrete provider name.
pub struct ResolvedS3Credentials {
    pub provider: Arc<dyn ProvideS3Credentials>,
    pub source: &'static str,
}

/// Resolved GCS HMAC keys or an IAM/Broker bearer-token provider.
pub struct ResolvedGcsCredentials {
    pub provider: crate::gcs::GcsCredentials,
    pub source: &'static str,
}

/// Resolved Azure account key, IAM token provider, or Broker SAS provider.
pub struct ResolvedAzureCredentials {
    pub provider: crate::azure::AzureCredentials,
    pub source: &'static str,
}

/// Selection owns its parameters; raw selectors and optional Broker DTOs never
/// enter credential acquisition or refresh.
pub(crate) enum SelectedCredentials<K, I> {
    AkSk(K),
    Iam(I),
    Broker(broker::NormalizedBrokerConfig),
}

impl<K, I> SelectedCredentials<K, I> {
    pub(crate) fn broker(&self) -> Option<&broker::NormalizedBrokerConfig> {
        match self {
            Self::Broker(config) => Some(config),
            _ => None,
        }
    }
}

pub(crate) enum S3Iam {
    Default { region: Option<String> },
    InstanceProfile,
    WebIdentity,
    Aliyun,
    Tencent,
    Huawei,
}

impl S3Iam {
    fn name(&self) -> &'static str {
        match self {
            Self::Default { .. } => "iam",
            Self::InstanceProfile => "aws-instance-profile",
            Self::WebIdentity => "aws-web-identity",
            Self::Aliyun => "aliyun-oidc",
            Self::Tencent => "tencent-oidc",
            Self::Huawei => "huawei-agency",
        }
    }
}
pub(crate) enum GcsIam {
    Default,
    Metadata,
}
pub(crate) enum AzureIam {
    Managed,
    Workload,
}
pub(crate) type SelectedS3 = SelectedCredentials<S3Credentials, S3Iam>;
pub(crate) type SelectedGcs = SelectedCredentials<crate::GcsHmacCredentials, GcsIam>;
pub(crate) type SelectedAzure = SelectedCredentials<String, AzureIam>;

fn select_broker(
    options: CredentialOptions,
    env: EnvFn<'_>,
    csp: &str,
    account: Option<&str>,
) -> Result<broker::NormalizedBrokerConfig, String> {
    let config = match options.broker {
        Some(config) => config,
        None => broker::config_from_env(env)?,
    };
    broker::normalize_config(&config, csp, account)
}

pub(crate) fn select_s3(
    keys: Option<S3Credentials>,
    options: CredentialOptions,
    env: EnvFn<'_>,
) -> Result<SelectedS3, String> {
    Ok(
        match CredentialMode::select(options.source.as_deref(), keys.is_some())? {
            CredentialMode::AkSk => {
                let keys = keys.ok_or("S3 aksk mode requires access key and secret key")?;
                if keys.access_key_id.is_empty() || keys.secret_access_key.is_empty() {
                    return Err("S3 aksk mode requires nonempty access key and secret key".into());
                }
                SelectedCredentials::AkSk(keys)
            }
            CredentialMode::Broker => {
                SelectedCredentials::Broker(select_broker(options, env, broker::CSP_AWS, None)?)
            }
            CredentialMode::Iam => {
                SelectedCredentials::Iam(match options.source.as_deref().unwrap_or("auto") {
                    "auto" if AwsWebIdentity::required_env(env).is_some() => S3Iam::WebIdentity,
                    "auto" if AliyunOidc::required_env(env).is_some() => S3Iam::Aliyun,
                    "auto" if TencentOidc::required_env(env).is_some() => S3Iam::Tencent,
                    "auto" | "iam" => S3Iam::Default {
                        region: options.s3_region,
                    },
                    "aws-instance-profile" => S3Iam::InstanceProfile,
                    "aws-web-identity" => S3Iam::WebIdentity,
                    "aliyun-oidc" => S3Iam::Aliyun,
                    "tencent-oidc" => S3Iam::Tencent,
                    "huawei-agency" => S3Iam::Huawei,
                    other => return Err(format!("IAM provider {other:?} does not apply to S3")),
                })
            }
        },
    )
}

pub(crate) fn select_gcs(
    keys: Option<crate::GcsHmacCredentials>,
    options: CredentialOptions,
    env: EnvFn<'_>,
) -> Result<SelectedGcs, String> {
    Ok(
        match CredentialMode::select(options.source.as_deref(), keys.is_some())? {
            CredentialMode::AkSk => {
                let keys = keys.ok_or("GCS aksk mode requires an HMAC access ID and secret")?;
                if keys.access_key_id.is_empty() || keys.secret_access_key.is_empty() {
                    return Err("GCS aksk mode requires nonempty HMAC access ID and secret".into());
                }
                SelectedCredentials::AkSk(keys)
            }
            CredentialMode::Broker => {
                SelectedCredentials::Broker(select_broker(options, env, broker::CSP_GCP, None)?)
            }
            CredentialMode::Iam => SelectedCredentials::Iam(match options.source.as_deref() {
                None | Some("auto" | "iam") => GcsIam::Default,
                Some("gcp-metadata") => GcsIam::Metadata,
                Some(other) => return Err(format!("IAM provider {other:?} does not apply to GCS")),
            }),
        },
    )
}

pub(crate) fn select_azure(
    account: &str,
    key: Option<String>,
    mut options: CredentialOptions,
    env: EnvFn<'_>,
) -> Result<SelectedAzure, String> {
    options.source = options
        .source
        .or_else(|| env("TALON_ORIGIN_CREDENTIALS_SOURCE"));
    Ok(
        match CredentialMode::select(options.source.as_deref(), key.is_some())? {
            CredentialMode::AkSk => {
                let key = key
                    .filter(|key| !key.is_empty())
                    .ok_or("Azure aksk mode requires a storage account key")?;
                if account.is_empty() {
                    return Err("Azure aksk mode requires a storage account name".into());
                }
                SelectedCredentials::AkSk(key)
            }
            CredentialMode::Broker => SelectedCredentials::Broker(select_broker(
                options,
                env,
                broker::CSP_AZURE,
                Some(account),
            )?),
            CredentialMode::Iam => SelectedCredentials::Iam(match options.source.as_deref() {
                Some("azure-managed-identity") => AzureIam::Managed,
                Some("azure-workload-identity") => AzureIam::Workload,
                None | Some("auto" | "iam") => {
                    if env("AZURE_CLIENT_ID").filter(|v| !v.is_empty()).is_none() {
                        return Err("Azure IAM requires AZURE_CLIENT_ID".into());
                    }
                    if env("AZURE_FEDERATED_TOKEN_FILE")
                        .filter(|v| !v.is_empty())
                        .is_none()
                    {
                        AzureIam::Managed
                    } else {
                        AzureIam::Workload
                    }
                }
                Some(other) => {
                    return Err(format!("IAM provider {other:?} does not apply to Azure"))
                }
            }),
        },
    )
}

pub(crate) struct ResolutionContext<'a> {
    env: EnvFn<'a>,
    http: Arc<dyn HttpClient>,
    observer: Arc<dyn CredentialsObserver>,
    process_environment: bool,
}

impl ResolutionContext<'static> {
    pub(crate) fn process(
        http: Arc<dyn HttpClient>,
        observer: Arc<dyn CredentialsObserver>,
    ) -> Self {
        Self {
            env: &env_var,
            http,
            observer,
            process_environment: true,
        }
    }
}

trait CredentialResolver {
    type Output;
    type Keys;
    type Iam;
    fn aksk(self, keys: Self::Keys) -> Self::Output;
    async fn iam(
        self,
        provider: Self::Iam,
        context: ResolutionContext<'_>,
    ) -> Result<Self::Output, String>;
    async fn broker(
        self,
        broker: broker::NormalizedBrokerConfig,
        context: ResolutionContext<'_>,
    ) -> Result<Self::Output, String>;
}

async fn resolve_credentials<R: CredentialResolver>(
    resolver: R,
    selected: SelectedCredentials<R::Keys, R::Iam>,
    context: ResolutionContext<'_>,
) -> Result<R::Output, String> {
    match selected {
        SelectedCredentials::AkSk(keys) => Ok(resolver.aksk(keys)),
        SelectedCredentials::Iam(provider) => resolver.iam(provider, context).await,
        SelectedCredentials::Broker(broker) => resolver.broker(broker, context).await,
    }
}

struct S3Resolver;
async fn refreshing_s3<F: CredentialsFetch<Value = S3Credentials>>(
    fetcher: F,
    observer: Arc<dyn CredentialsObserver>,
) -> Result<ResolvedS3Credentials, String> {
    let source = fetcher.source();
    let provider =
        RefreshingCredentials::bootstrap(fetcher, RefreshPolicy::default(), observer).await?;
    Ok(ResolvedS3Credentials { provider, source })
}
impl CredentialResolver for S3Resolver {
    type Output = ResolvedS3Credentials;
    type Keys = S3Credentials;
    type Iam = S3Iam;
    fn aksk(self, keys: Self::Keys) -> Self::Output {
        ResolvedS3Credentials {
            provider: Arc::new(StaticS3Credentials::new(keys)),
            source: "aksk",
        }
    }
    async fn broker(
        self,
        broker: broker::NormalizedBrokerConfig,
        context: ResolutionContext<'_>,
    ) -> Result<Self::Output, String> {
        let provider = BrokerCredentials::bootstrap(
            BrokerFetch::<S3Credentials>::new(broker, context.http),
            RefreshPolicy::default(),
            context.observer,
        )
        .await?;
        Ok(ResolvedS3Credentials {
            provider,
            source: "broker",
        })
    }
    async fn iam(
        self,
        provider: Self::Iam,
        context: ResolutionContext<'_>,
    ) -> Result<Self::Output, String> {
        let env = context.env;
        let selector = provider.name();
        let missing = |vars: &str| format!("credentials source {selector} requires {vars}");
        let http = context.http;
        let observer = context.observer;
        match provider {
            S3Iam::InstanceProfile => {
                let http = if context.process_environment { metadata_http(Duration::from_secs(5))? } else { http };
                refreshing_s3(AwsInstanceProfile::from_env(env, http)?, observer).await
            }
            S3Iam::WebIdentity => refreshing_s3(AwsWebIdentity::from_env(env, http)
                .ok_or_else(|| missing("AWS_ROLE_ARN and AWS_WEB_IDENTITY_TOKEN_FILE"))?, observer).await,
            S3Iam::Aliyun => refreshing_s3(AliyunOidc::from_env(env, http)
                .ok_or_else(|| missing("ALIBABA_CLOUD_ROLE_ARN, ALIBABA_CLOUD_OIDC_PROVIDER_ARN and ALIBABA_CLOUD_OIDC_TOKEN_FILE"))?, observer).await,
            S3Iam::Tencent => refreshing_s3(TencentOidc::from_env(env, http)
                .ok_or_else(|| missing("TKE_ROLE_ARN, TKE_PROVIDER_ID and TKE_WEB_IDENTITY_TOKEN_FILE"))?, observer).await,
            S3Iam::Huawei => refreshing_s3(HuaweiAgency::from_env(env, http), observer).await,
            S3Iam::Default { region } => {
                if !context.process_environment {
                    return Err("no injected workload identity; AWS SDK IAM discovery requires the process-environment resolver".into());
                }
                use aws_smithy_http_client::tls::{rustls_provider::CryptoMode, Provider};
                let http = aws_smithy_http_client::Builder::new()
                    .tls_provider(Provider::Rustls(CryptoMode::Ring)).build_https();
                let config = aws_config::provider_config::ProviderConfig::default().with_http_client(http);
                let mut builder = aws_config::default_provider::credentials::DefaultCredentialsChain::builder()
                    .configure(config);
                builder.set_region(region.map(aws_config::Region::new));
                let chain = builder.build().await;
                refreshing_s3(AwsDefaultCredentials(chain), observer).await
            }
        }
    }
}
struct GcsResolver;
impl CredentialResolver for GcsResolver {
    type Output = ResolvedGcsCredentials;
    type Keys = crate::GcsHmacCredentials;
    type Iam = GcsIam;
    fn aksk(self, keys: Self::Keys) -> Self::Output {
        ResolvedGcsCredentials {
            provider: crate::GcsCredentials::Hmac(keys),
            source: "aksk",
        }
    }
    async fn broker(
        self,
        broker: broker::NormalizedBrokerConfig,
        context: ResolutionContext<'_>,
    ) -> Result<Self::Output, String> {
        let provider = BrokerCredentials::bootstrap(
            BrokerFetch::<GcpBearerToken>::new(broker, context.http),
            RefreshPolicy::default(),
            context.observer,
        )
        .await?;
        Ok(ResolvedGcsCredentials {
            provider: crate::GcsCredentials::Bearer(provider),
            source: "broker",
        })
    }
    async fn iam(
        self,
        provider: Self::Iam,
        context: ResolutionContext<'_>,
    ) -> Result<Self::Output, String> {
        let (provider, source): (Arc<dyn ProvideBearerToken>, _) = match provider {
            GcsIam::Metadata => {
                let fetcher = GcpMetadataToken::from_env(context.env, context.http);
                (
                    RefreshingCredentials::bootstrap(
                        fetcher,
                        RefreshPolicy::default(),
                        context.observer,
                    )
                    .await?,
                    "gcp-metadata",
                )
            }
            GcsIam::Default => {
                if !context.process_environment {
                    return Err(
                        "GCP ADC discovery requires the process-environment resolver".into(),
                    );
                }
                let _ = rustls::crypto::ring::default_provider().install_default();
                let credentials = google_cloud_auth::credentials::Builder::default()
                    .with_scopes(["https://www.googleapis.com/auth/cloud-platform"])
                    .build_access_token_credentials()
                    .map_err(|_| {
                        "GCP ADC configuration is invalid (credential details suppressed)"
                    })?;
                let provider = Arc::new(GcpDefaultCredentials {
                    credentials,
                    current: RwLock::new(Arc::new(String::new())),
                    observer: context.observer,
                });
                provider.prepare().await?;
                (provider, "gcp-adc")
            }
        };
        Ok(ResolvedGcsCredentials {
            provider: crate::gcs::GcsCredentials::Bearer(provider),
            source,
        })
    }
}
struct AzureResolver;
impl CredentialResolver for AzureResolver {
    type Output = ResolvedAzureCredentials;
    type Keys = String;
    type Iam = AzureIam;
    fn aksk(self, key: Self::Keys) -> Self::Output {
        ResolvedAzureCredentials {
            provider: crate::AzureCredentials::SharedKey(key),
            source: "aksk",
        }
    }
    async fn broker(
        self,
        broker: broker::NormalizedBrokerConfig,
        context: ResolutionContext<'_>,
    ) -> Result<Self::Output, String> {
        let provider = BrokerCredentials::bootstrap(
            BrokerFetch::<crate::AzureSas>::new(broker, context.http),
            RefreshPolicy::default(),
            context.observer,
        )
        .await?;
        Ok(ResolvedAzureCredentials {
            provider: crate::AzureCredentials::BrokerSas(provider),
            source: "broker",
        })
    }
    async fn iam(
        self,
        provider: Self::Iam,
        context: ResolutionContext<'_>,
    ) -> Result<Self::Output, String> {
        let (provider, source): (Arc<dyn ProvideBearerToken>, _) = if matches!(
            provider,
            AzureIam::Managed
        ) {
            let http = if context.process_environment {
                metadata_http(AZURE_IMDS_TIMEOUT)?
            } else {
                context.http
            };
            let fetcher = AzureManagedIdentity::from_env(context.env, http)?;
            (
                RefreshingCredentials::bootstrap(
                    fetcher,
                    RefreshPolicy::default(),
                    context.observer,
                )
                .await?,
                "azure-managed-identity",
            )
        } else {
            let fetcher = AzureWorkloadIdentity::from_env(context.env, context.http).ok_or(
                "Azure workload identity requires AZURE_CLIENT_ID, AZURE_TENANT_ID, and AZURE_FEDERATED_TOKEN_FILE in the environment")?;
            (
                RefreshingCredentials::bootstrap(
                    fetcher,
                    RefreshPolicy::default(),
                    context.observer,
                )
                .await?,
                "azure-workload-identity",
            )
        };
        Ok(ResolvedAzureCredentials {
            provider: crate::azure::AzureCredentials::Bearer(provider),
            source,
        })
    }
}

pub(crate) async fn acquire_s3(
    selected: SelectedS3,
    context: ResolutionContext<'_>,
) -> Result<ResolvedS3Credentials, String> {
    resolve_credentials(S3Resolver, selected, context).await
}
pub(crate) async fn acquire_gcs(
    selected: SelectedGcs,
    context: ResolutionContext<'_>,
) -> Result<ResolvedGcsCredentials, String> {
    resolve_credentials(GcsResolver, selected, context).await
}
pub(crate) async fn acquire_azure(
    selected: SelectedAzure,
    context: ResolutionContext<'_>,
) -> Result<ResolvedAzureCredentials, String> {
    resolve_credentials(AzureResolver, selected, context).await
}

/// Resolve S3 AK/SK, IAM, or Broker credentials. Explicit Broker settings take precedence over environment settings.
pub async fn resolve_s3_credentials(
    keys: Option<S3Credentials>,
    options: impl Into<CredentialOptions>,
    http: Arc<dyn HttpClient>,
    observer: Arc<dyn CredentialsObserver>,
) -> Result<ResolvedS3Credentials, String> {
    acquire_s3(
        select_s3(keys, options.into(), &env_var)?,
        ResolutionContext::process(http, observer),
    )
    .await
}
/// Resolve GCS HMAC keys, IAM tokens, or Broker tokens.
pub async fn resolve_gcs_credentials(
    keys: Option<crate::GcsHmacCredentials>,
    options: impl Into<CredentialOptions>,
    http: Arc<dyn HttpClient>,
    observer: Arc<dyn CredentialsObserver>,
) -> Result<ResolvedGcsCredentials, String> {
    acquire_gcs(
        select_gcs(keys, options.into(), &env_var)?,
        ResolutionContext::process(http, observer),
    )
    .await
}
/// Resolve Azure account keys, IAM tokens, or Broker SAS.
pub async fn resolve_azure_credentials(
    account: &str,
    key: Option<String>,
    options: impl Into<CredentialOptions>,
    http: Arc<dyn HttpClient>,
    observer: Arc<dyn CredentialsObserver>,
) -> Result<ResolvedAzureCredentials, String> {
    acquire_azure(
        select_azure(account, key, options.into(), &env_var)?,
        ResolutionContext::process(http, observer),
    )
    .await
}

#[cfg(test)]
pub(crate) async fn resolve_s3_credentials_with_env(
    env: EnvFn<'_>,
    keys: Option<S3Credentials>,
    selector: Option<&str>,
    http: Arc<dyn HttpClient>,
    observer: Arc<dyn CredentialsObserver>,
) -> Result<ResolvedS3Credentials, String> {
    acquire_s3(
        select_s3(keys, selector.into(), env)?,
        ResolutionContext {
            env,
            http,
            observer,
            process_environment: false,
        },
    )
    .await
}
#[cfg(test)]
pub(crate) async fn resolve_gcs_credentials_with_env(
    env: EnvFn<'_>,
    keys: Option<crate::GcsHmacCredentials>,
    selector: Option<&str>,
    http: Arc<dyn HttpClient>,
    observer: Arc<dyn CredentialsObserver>,
) -> Result<ResolvedGcsCredentials, String> {
    acquire_gcs(
        select_gcs(keys, selector.into(), env)?,
        ResolutionContext {
            env,
            http,
            observer,
            process_environment: false,
        },
    )
    .await
}
#[cfg(test)]
pub(crate) async fn resolve_azure_credentials_with_env(
    env: EnvFn<'_>,
    account: &str,
    key: Option<String>,
    selector: Option<&str>,
    http: Arc<dyn HttpClient>,
    observer: Arc<dyn CredentialsObserver>,
) -> Result<ResolvedAzureCredentials, String> {
    acquire_azure(
        select_azure(account, key, selector.into(), env)?,
        ResolutionContext {
            env,
            http,
            observer,
            process_environment: false,
        },
    )
    .await
}

/// Whether the AKS workload-identity env contract is present.
pub fn azure_workload_identity_available() -> bool {
    azure_workload_identity_available_with_env(&env_var)
}

/// [`azure_workload_identity_available`] with an injectable environment.
pub fn azure_workload_identity_available_with_env(env: EnvFn<'_>) -> bool {
    env("AZURE_CLIENT_ID").is_some()
        && env("AZURE_TENANT_ID").is_some()
        && env("AZURE_FEDERATED_TOKEN_FILE").is_some()
}
