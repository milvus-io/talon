use super::*;

pub(super) fn read_token(path: &PathBuf) -> Result<String, String> {
    std::fs::read_to_string(path)
        .map(|token| token.trim().to_string())
        .map_err(|error| format!("identity token file is unreadable: {error}"))
}

pub(super) fn form_body(pairs: &[(&str, &str)]) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (name, value) in pairs {
        serializer.append_pair(name, value);
    }
    serializer.finish()
}

pub(super) fn json_body(body: &[u8]) -> Result<serde_json::Value, String> {
    serde_json::from_slice(body).map_err(|_| "response is not valid JSON".to_string())
}

/// Bounded provider error identifier from a JSON error body, if present.
pub(super) fn json_error_code(body: &[u8], pointers: &[&str]) -> Option<String> {
    let value = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    pointers
        .iter()
        .find_map(|pointer| value.pointer(pointer))
        .and_then(|code| code.as_str())
        .map(|code| code.chars().take(64).collect())
}

pub(super) fn exchange_error(mechanism: &str, status: u16, code: Option<String>) -> String {
    match code {
        Some(code) => format!("{mechanism} exchange returned status {status} ({code})"),
        None => format!("{mechanism} exchange returned status {status}"),
    }
}

// --- Credential timestamps -----------------------------------------------

/// Parse a trimmed RFC3339 expiry, preserving offsets and fractional seconds.
/// Keep the workload exchanges' uppercase `T` separator contract. Invalid
/// timestamps yield `None`; existing callers treat that as unknown expiry.
pub(crate) fn parse_iso8601_utc(text: &str) -> Option<SystemTime> {
    let text = text.trim();
    if text.as_bytes().get(10) != Some(&b'T') {
        return None;
    }
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()
        .map(SystemTime::from)
}

/// Format Aliyun's `Timestamp` in UTC seconds, retaining the existing epoch
/// clamp for pre-epoch values and omitting fractional seconds.
pub(super) fn format_iso8601_utc(time: SystemTime) -> String {
    let time: chrono::DateTime<chrono::Utc> = time.max(UNIX_EPOCH).into();
    time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

pub(super) fn expires_in_seconds(now: SystemTime, seconds: u64) -> SystemTime {
    now + Duration::from_secs(seconds)
}

pub(super) fn metadata_origin(endpoint: Option<String>) -> Result<url::Url, String> {
    let endpoint = endpoint.unwrap_or_else(|| "http://169.254.169.254".into());
    let url = url::Url::parse(&endpoint).map_err(|_| "invalid metadata endpoint")?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return Err(
            "metadata endpoint must be an HTTP(S) origin without userinfo, path, query or fragment"
                .into(),
        );
    }
    Ok(url)
}

/// VM metadata must not inherit origin proxies/retries or follow redirects.
/// One client is shared across all refreshes of the resolved provider.
pub(super) fn metadata_http(timeout: Duration) -> Result<Arc<dyn HttpClient>, String> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(2))
        .timeout(timeout)
        .build()
        .map_err(|_| "cannot initialize metadata HTTP client")?;
    Ok(Arc::new(crate::ReqwestClient::with_client(client)))
}
