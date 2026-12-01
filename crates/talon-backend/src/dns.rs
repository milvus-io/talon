//! Shared system DNS resolution for the origin HTTP transports.

use std::{
    collections::HashMap,
    future::Future,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use tokio::{runtime::Handle, sync::watch};

const DNS_CACHE_TTL: Duration = Duration::from_secs(60);
const MAX_CACHED_NAMES: usize = 4096;

type LookupResult = Result<Arc<ResolvedAddresses>, Arc<io::Error>>;
type LookupReceiver = watch::Receiver<Option<LookupResult>>;

struct ResolvedAddresses {
    addresses: Vec<SocketAddr>,
    next: AtomicUsize,
}

impl ResolvedAddresses {
    fn for_connection(&self) -> Vec<SocketAddr> {
        let mut addresses = self.addresses.clone();
        let next = self.next.fetch_add(1, Ordering::Relaxed);
        // Keep the system resolver's address-family preference. Rotate within
        // each family so a cached S3 answer doesn't pin every dial to one IP.
        for family in addresses.chunk_by_mut(|a, b| a.is_ipv4() == b.is_ipv4()) {
            let offset = next % family.len();
            family.rotate_left(offset);
        }
        addresses
    }
}

struct CacheEntry {
    addresses: Arc<ResolvedAddresses>,
    expires: Instant,
}

#[derive(Default)]
struct State {
    cached: HashMap<String, CacheEntry>,
    pending: HashMap<String, LookupReceiver>,
}

impl State {
    fn remember(&mut self, host: String, addresses: Arc<ResolvedAddresses>) {
        let now = Instant::now();
        if self.cached.len() >= MAX_CACHED_NAMES {
            self.cached.retain(|_, entry| entry.expires > now);
            if self.cached.len() >= MAX_CACHED_NAMES {
                if let Some(oldest) = self
                    .cached
                    .iter()
                    .min_by_key(|(_, entry)| entry.expires)
                    .map(|(host, _)| host.clone())
                {
                    self.cached.remove(&oldest);
                }
            }
        }
        self.cached.insert(
            host,
            CacheEntry {
                addresses,
                expires: now + DNS_CACHE_TTL,
            },
        );
    }
}

#[derive(Clone, Default)]
pub(crate) struct DnsResolver {
    state: Arc<Mutex<State>>,
}

impl DnsResolver {
    pub(crate) fn shared() -> Arc<Self> {
        static RESOLVER: OnceLock<Arc<DnsResolver>> = OnceLock::new();
        Arc::clone(RESOLVER.get_or_init(|| Arc::new(Self::default())))
    }

    pub(crate) async fn resolve_host(
        &self,
        host: &str,
        runtime: &Handle,
    ) -> Result<Vec<SocketAddr>, Arc<io::Error>> {
        // Store addresses with port zero. Each transport applies its own port
        // at dial time, and IPv6 scope IDs from getaddrinfo stay intact.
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
        // Keep a trailing dot: it changes the system resolver's search rules.
        let key = host.to_ascii_lowercase();
        let (mut receiver, pending) = {
            let mut state = self.state.lock().unwrap();
            if let Some(hit) = state.cached.get(&key) {
                if hit.expires > Instant::now() {
                    return Ok(hit.addresses.for_connection());
                }
                state.cached.remove(&key);
            }
            if let Some(in_flight) = state.pending.get(&key) {
                (in_flight.clone(), None)
            } else {
                let (sender, receiver) = watch::channel(None);
                state.pending.insert(key.clone(), receiver.clone());
                let pending = PendingLookup {
                    host: key,
                    state: Arc::clone(&self.state),
                    sender: Some(sender),
                };
                (receiver, Some(pending))
            }
        };

        if let Some(pending) = pending {
            let host = host.to_owned();
            // A dial timeout only drops its waiter. The shared Tokio task owns
            // the lookup, publication, and cleanup of the in-flight entry.
            runtime.spawn(async move {
                let result = lookup(host).await;
                pending.finish(result);
            });
        }
        let completed = receiver.wait_for(Option::is_some).await.map_err(|_| {
            Arc::new(io::Error::new(
                io::ErrorKind::Interrupted,
                "DNS lookup task stopped",
            ))
        })?;
        match completed
            .as_ref()
            .expect("wait_for returned a completed lookup")
        {
            Ok(addresses) => Ok(addresses.for_connection()),
            Err(error) => Err(Arc::clone(error)),
        }
    }
}

struct PendingLookup {
    host: String,
    state: Arc<Mutex<State>>,
    sender: Option<watch::Sender<Option<LookupResult>>>,
}

impl PendingLookup {
    fn finish(mut self, result: io::Result<Vec<SocketAddr>>) {
        let result = result.and_then(|addresses| {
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
        });
        let sender = self.sender.take().expect("pending lookup owns its sender");
        let mut state = self.state.lock().unwrap();
        if let Ok(addresses) = &result {
            state.remember(self.host.clone(), Arc::clone(addresses));
        }
        state.pending.remove(&self.host);
        sender.send_replace(Some(result.map_err(Arc::new)));
    }
}

impl Drop for PendingLookup {
    fn drop(&mut self) {
        // Also runs if the Tokio runtime cancels the lookup before it starts.
        if self.sender.is_some() {
            self.state.lock().unwrap().pending.remove(&self.host);
        }
    }
}

impl Resolve for DnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let resolver = self.clone();
        Box::pin(async move {
            let addresses = resolver
                .resolve_host(name.as_str(), &Handle::current())
                .await?;
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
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
    async fn cached_addresses_rotate_and_expired_entries_refresh() {
        let resolver = DnsResolver::default();
        let runtime = Handle::current();
        let first = ip("192.0.2.1:0");
        let second = ip("192.0.2.2:0");
        let ipv6 = ip("[2001:db8::1]:0");
        let before = Instant::now();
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
        {
            let mut state = resolver.state.lock().unwrap();
            let entry = state.cached.get_mut("s3.example").unwrap();
            assert!(entry.expires >= before + DNS_CACHE_TTL);
            assert!(entry.expires <= Instant::now() + DNS_CACHE_TTL);
            entry.expires = Instant::now();
        }
        let refreshed = resolver
            .resolve_with("s3.example", &runtime, |_| async {
                Ok(vec![ip("192.0.2.3:0")])
            })
            .await
            .unwrap();
        assert_eq!(refreshed, [ip("192.0.2.3:0")]);
    }

    #[tokio::test]
    async fn dropping_the_first_waiter_keeps_the_lookup_running() {
        let resolver = DnsResolver::default();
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
    fn dropping_the_runtime_cleans_up_the_lookup() {
        let resolver = DnsResolver::default();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let lookup = resolver.resolve_with("s3.example", runtime.handle(), |_| {
                std::future::pending::<io::Result<Vec<SocketAddr>>>()
            });
            tokio::pin!(lookup);
            assert!(poll!(&mut lookup).is_pending());
            assert!(resolver
                .state
                .lock()
                .unwrap()
                .pending
                .contains_key("s3.example"));
        });
        drop(runtime);
        assert!(resolver.state.lock().unwrap().pending.is_empty());
    }
}
