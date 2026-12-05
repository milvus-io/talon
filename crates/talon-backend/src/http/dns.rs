//! Reqwest adapter for the shared DNS cache.

use std::sync::{Arc, OnceLock};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use talon_core::dns_cache::DnsResolver as CachedDnsResolver;
use tokio::runtime::Handle;

pub(crate) struct DnsResolver;

impl DnsResolver {
    pub(crate) fn shared() -> Arc<Self> {
        static ADAPTER: OnceLock<Arc<DnsResolver>> = OnceLock::new();
        Arc::clone(ADAPTER.get_or_init(|| Arc::new(Self)))
    }
}

impl Resolve for DnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addresses = CachedDnsResolver::shared()
                .resolve_host(name.as_str(), &Handle::current())
                .await?;
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}
