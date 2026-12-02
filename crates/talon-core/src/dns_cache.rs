//! System hostname resolution with Moka's TTL cache and coalesced misses.

use std::{
    future::Future,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, OnceLock,
    },
    time::Duration,
};

use moka::future::Cache;
use tokio::runtime::Handle;

const DNS_CACHE_TTL: Duration = Duration::from_secs(60);
const MAX_CACHED_NAMES: u64 = 4096;

struct ResolvedAddresses {
    addresses: Vec<SocketAddr>,
    next: AtomicUsize,
}

impl ResolvedAddresses {
    fn for_connection(&self) -> Vec<SocketAddr> {
        let mut addresses = self.addresses.clone();
        let next = self.next.fetch_add(1, Ordering::Relaxed);
        // Rotate addresses without changing the system resolver's family order.
        for family in addresses.chunk_by_mut(|a, b| a.is_ipv4() == b.is_ipv4()) {
            family.rotate_left(next % family.len());
        }
        addresses
    }
}

/// System resolver with a cache initialized on the first hostname lookup.
#[derive(Default)]
pub struct DnsResolver {
    cache: OnceLock<Cache<String, Arc<ResolvedAddresses>>>,
}

impl DnsResolver {
    /// The process-wide resolver used by origin transports.
    pub fn shared() -> &'static Self {
        static RESOLVER: DnsResolver = DnsResolver {
            cache: OnceLock::new(),
        };
        &RESOLVER
    }

    /// Resolve a hostname to socket addresses with port zero.
    pub async fn resolve_host(
        &self,
        host: &str,
        runtime: &Handle,
    ) -> Result<Vec<SocketAddr>, Arc<io::Error>> {
        self.resolve_with(host, runtime, |host| async move {
            Ok(tokio::net::lookup_host((host.as_str(), 0)).await?.collect())
        })
        .await
    }

    async fn resolve_with<F, Fut>(
        &self,
        host: &str,
        runtime: &Handle,
        lookup: F,
    ) -> Result<Vec<SocketAddr>, Arc<io::Error>>
    where
        F: FnOnce(String) -> Fut + Send + 'static,
        Fut: Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'static,
    {
        let cache = self.cache.get_or_init(|| {
            Cache::builder()
                .time_to_live(DNS_CACHE_TTL)
                .max_capacity(MAX_CACHED_NAMES)
                .build()
        });
        // A trailing dot affects the system resolver's search rules.
        let key = host.to_ascii_lowercase();
        if let Some(addresses) = cache.get(&key).await {
            return Ok(addresses.for_connection());
        }

        let cache = cache.clone();
        let host = host.to_owned();
        // Keep Moka's initializer alive if a caller drops its dial future.
        let result = runtime
            .spawn(async move {
                cache
                    .try_get_with(key, async move {
                        let addresses = lookup(host).await?;
                        if addresses.is_empty() {
                            return Err(io::Error::new(
                                io::ErrorKind::NotFound,
                                "DNS returned no addresses",
                            ));
                        }
                        Ok(Arc::new(ResolvedAddresses {
                            addresses,
                            next: AtomicUsize::new(0),
                        }))
                    })
                    .await
            })
            .await
            .map_err(|error| Arc::new(io::Error::new(io::ErrorKind::Interrupted, error)))?;
        Ok(result?.for_connection())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{future::join_all, poll};
    use tokio::sync::oneshot;

    fn ip(address: &str) -> SocketAddr {
        address.parse().unwrap()
    }

    #[tokio::test]
    async fn concurrent_dials_share_one_lookup() {
        let resolver = DnsResolver::default();
        let runtime = Handle::current();
        let calls = Arc::new(AtomicUsize::new(0));
        let lookups = (0..1_700).map(|_| {
            let calls = Arc::clone(&calls);
            resolver.resolve_with("s3.example", &runtime, |_| async move {
                calls.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
                Ok(vec![ip("192.0.2.1:0")])
            })
        });
        let answers = join_all(lookups).await;
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(answers
            .iter()
            .all(|answer| answer.as_deref().unwrap() == [ip("192.0.2.1:0")]));
    }

    #[tokio::test]
    async fn cached_addresses_rotate_and_have_a_sixty_second_ttl() {
        let resolver = DnsResolver::default();
        let runtime = Handle::current();
        let first = ip("192.0.2.1:0");
        let second = ip("192.0.2.2:0");
        let ipv6 = ip("[2001:db8::1]:0");
        let initial = resolver
            .resolve_with("s3.example", &runtime, move |_| async move {
                Ok(vec![first, second, ipv6])
            })
            .await
            .unwrap();
        let cached = resolver
            .resolve_with("S3.EXAMPLE", &runtime, |_| async {
                panic!("case-equivalent host should hit the cache")
            })
            .await
            .unwrap();
        assert_eq!(initial, [first, second, ipv6]);
        assert_eq!(cached, [second, first, ipv6]);
        let cache = resolver.cache.get().unwrap();
        assert_eq!(cache.policy().time_to_live(), Some(Duration::from_secs(60)));
    }

    #[tokio::test]
    async fn dropping_the_first_waiter_keeps_the_lookup_running() {
        let resolver = Arc::new(DnsResolver::default());
        let runtime = Handle::current();
        let (started, running) = oneshot::channel();
        let (finish, wait) = oneshot::channel();
        let first = tokio::spawn({
            let resolver = resolver.clone();
            let runtime = runtime.clone();
            async move {
                resolver
                    .resolve_with("s3.example", &runtime, |_| async move {
                        started.send(()).unwrap();
                        wait.await.unwrap();
                        Ok(vec![ip("192.0.2.1:0")])
                    })
                    .await
            }
        });
        running.await.unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        let second = resolver.resolve_with("s3.example", &runtime, |_| async {
            panic!("cancelling a waiter must not restart the lookup")
        });
        tokio::pin!(second);
        assert!(poll!(&mut second).is_pending());
        finish.send(()).unwrap();
        assert_eq!(second.await.unwrap(), [ip("192.0.2.1:0")]);
    }

    #[tokio::test]
    async fn failed_and_empty_resolutions_can_be_retried() {
        let resolver = DnsResolver::default();
        let runtime = Handle::current();
        let failure = resolver
            .resolve_with("s3.example", &runtime, |_| async {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "example DNS timeout",
                ))
            })
            .await
            .unwrap_err();
        assert_eq!(failure.kind(), io::ErrorKind::TimedOut);
        let empty = resolver
            .resolve_with("s3.example", &runtime, |_| async { Ok(Vec::new()) })
            .await
            .unwrap_err();
        assert_eq!(empty.kind(), io::ErrorKind::NotFound);
        let retry = resolver
            .resolve_with("s3.example", &runtime, |_| async {
                Ok(vec![ip("192.0.2.1:0")])
            })
            .await
            .unwrap();
        assert_eq!(retry, [ip("192.0.2.1:0")]);
    }

    #[test]
    fn dropping_the_runtime_allows_a_retry() {
        let resolver = DnsResolver::default();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (started, running) = oneshot::channel();
            let lookup = resolver.resolve_with("s3.example", runtime.handle(), |_| async move {
                started.send(()).unwrap();
                std::future::pending::<io::Result<Vec<SocketAddr>>>().await
            });
            tokio::select! {
                result = running => result.unwrap(),
                _ = lookup => panic!("lookup must be pending when the runtime stops"),
            }
        });
        drop(runtime);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let retry = resolver.resolve_with("s3.example", runtime.handle(), |_| async {
                Ok(vec![ip("192.0.2.1:0")])
            });
            let addresses = tokio::time::timeout(Duration::from_secs(1), retry)
                .await
                .expect("retry did not finish")
                .unwrap();
            assert_eq!(addresses, [ip("192.0.2.1:0")]);
        });
    }
}
