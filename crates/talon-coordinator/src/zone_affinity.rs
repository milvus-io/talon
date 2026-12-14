use std::net::IpAddr;

use talon_core::worker_membership::WorkerDiscovery;
use tokio::task::JoinSet;

/// Adds a connection-local hint to an otherwise shared discovery response.
#[derive(Default)]
pub(super) struct ZoneAffinity {
    enabled: bool,
    #[cfg(feature = "kubernetes")]
    topology: Option<kubernetes::TopologyCache>,
}

impl ZoneAffinity {
    pub(super) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            #[cfg(feature = "kubernetes")]
            topology: enabled.then(kubernetes::TopologyCache::default),
        }
    }

    pub(super) fn spawn_watches(&self) -> JoinSet<()> {
        #[cfg(feature = "kubernetes")]
        if let Some(topology) = &self.topology {
            let mut tasks = JoinSet::new();
            topology.spawn_watches(&mut tasks);
            return tasks;
        }
        #[cfg(not(feature = "kubernetes"))]
        if self.enabled {
            tracing::warn!("Kubernetes support is required to discover client zones");
        }
        JoinSet::new()
    }

    pub(super) fn advertise(&self, view: &mut WorkerDiscovery, _peer_ip: IpAddr) {
        view.zone_affinity = self.enabled;
        #[cfg(feature = "kubernetes")]
        if let Some(topology) = &self.topology {
            view.client_zone = topology.zone(_peer_ip);
        }
    }
}

#[cfg(feature = "kubernetes")]
mod kubernetes {
    use std::collections::{hash_map::Entry, HashMap};
    use std::fmt::Debug;
    use std::io;
    use std::sync::{Arc, RwLock};
    use std::time::Duration;

    use anyhow::{ensure, Context};
    use axum::body::Body;
    use axum::http::StatusCode;
    use futures::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
    use futures::TryStreamExt;
    use k8s_openapi::api::core::v1::{Node, Pod};
    use kube::api::{ListParams, WatchEvent, WatchParams};
    use kube::core::Request;
    use kube::{Api, Resource, ResourceExt};
    use serde::de::DeserializeOwned;
    use talon_core::worker_membership::MAX_CLIENT_ZONE_BYTES;
    use tokio::time::{sleep, timeout, Instant};

    use super::*;

    const ZONE_LABEL: &str = "topology.kubernetes.io/zone";
    const LIST_PAGE_SIZE: u32 = 500;
    const MAX_WATCH_EVENT_BYTES: usize = 8 * 1024 * 1024;
    const WATCH_TIMEOUT_SECONDS: u32 = 30;
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(WATCH_TIMEOUT_SECONDS as u64 + 5);
    const WATCH_RETRY: Duration = Duration::from_secs(5);

    #[derive(Clone, Default)]
    pub(super) struct TopologyCache(Arc<RwLock<Topology>>);

    impl TopologyCache {
        pub(super) fn zone(&self, peer_ip: IpAddr) -> Option<String> {
            let topology = self.0.read().unwrap();
            let node = topology.pods.as_ref()?.node(peer_ip.to_canonical())?;
            topology.nodes.as_ref()?.get(node).cloned()
        }

        pub(super) fn spawn_watches(&self, tasks: &mut JoinSet<()>) {
            let client = kube::Config::incluster_env()
                .map_err(anyhow::Error::from)
                .and_then(|config| Ok(kube::Client::try_from(config)?));
            let client = match client {
                Ok(client) => client,
                Err(error) => {
                    tracing::warn!(%error, "Kubernetes client zone discovery unavailable");
                    return;
                }
            };
            tasks.spawn(self.clone().watch(
                Api::all(client.clone()),
                |topology| &mut topology.nodes,
                apply_node,
                delete_node,
            ));
            tasks.spawn(self.clone().watch(
                Api::all(client),
                |topology| &mut topology.pods,
                PodLocations::apply,
                PodLocations::delete,
            ));
        }

        async fn watch<K, T>(
            self,
            api: Api<K>,
            cache: fn(&mut Topology) -> &mut Option<T>,
            apply: fn(&mut T, K),
            delete: fn(&mut T, K),
        ) where
            K: Resource<DynamicType = ()> + Clone + DeserializeOwned + Debug + Send + 'static,
            T: Default + Send,
        {
            let params = WatchParams::default().timeout(WATCH_TIMEOUT_SECONDS);
            let request = Request::new(api.resource_url());
            let client = api.clone().into_client();
            let mut resume_version = None;
            loop {
                let result = async {
                    let (snapshot, mut version) = match resume_version.take() {
                        Some(version) => (None, version),
                        None => {
                            let (entries, version) = list_snapshot(&api, apply).await?;
                            (Some(entries), version)
                        }
                    };
                    let started = Instant::now();
                    // Bound a stalled response even when the underlying
                    // connection stays active with other requests.
                    let version = timeout(REQUEST_TIMEOUT, async {
                        let mut watch = request.watch(&params, &version)?;
                        watch.extensions_mut().insert("watch");
                        let response = client.send(watch.map(Into::into)).await?;
                        ensure!(
                            response.status() == StatusCode::OK,
                            "Kubernetes topology watch returned {}", response.status()
                        );
                        // kube's event decoder suppresses truncated JSON and some I/O errors.
                        // Preserve those errors so only a clean EOF can retain the snapshot.
                        let body = Body::new(response.into_body())
                            .into_data_stream()
                            .map_err(io::Error::other)
                            .into_async_read();
                        let mut reader = BufReader::new(body);
                        let mut line = Vec::new();
                        if let Some(entries) = snapshot {
                            *cache(&mut self.0.write().unwrap()) = Some(entries);
                        }
                        loop {
                            line.clear();
                            // Read one extra byte to detect overflow without waiting for EOF.
                            let bytes = (&mut reader)
                                .take(MAX_WATCH_EVENT_BYTES as u64 + 1)
                                .read_until(b'\n', &mut line)
                                .await?;
                            ensure!(
                                bytes <= MAX_WATCH_EVENT_BYTES,
                                "Kubernetes topology watch event exceeds {MAX_WATCH_EVENT_BYTES} bytes"
                            );
                            if bytes == 0 {
                                break;
                            }
                            let line = std::str::from_utf8(&line)?;
                            let (item, update) = match serde_json::from_str::<WatchEvent<K>>(line)? {
                                WatchEvent::Added(item) | WatchEvent::Modified(item) => (item, apply),
                                WatchEvent::Deleted(item) => (item, delete),
                                WatchEvent::Bookmark(bookmark) => {
                                    version = resource_version(Some(bookmark.metadata.resource_version))?;
                                    continue;
                                }
                                WatchEvent::Error(error) => {
                                    return Err(kube::Error::Api(error).into())
                                }
                            };
                            version = resource_version(item.resource_version())?;
                            let mut topology = self.0.write().unwrap();
                            update(cache(&mut topology).as_mut().unwrap(), item);
                        }
                        Ok::<_, anyhow::Error>(version)
                    })
                    .await??;
                    Ok::<_, anyhow::Error>((version, started.elapsed()))
                }
                .await;

                // Keep serving a cleanly completed snapshot while resuming its cursor.
                let retry_delay = match result {
                    Ok((version, elapsed)) => {
                        resume_version = Some(version);
                        elapsed < WATCH_RETRY
                    }
                    Err(error) => {
                        *cache(&mut self.0.write().unwrap()) = None;
                        tracing::warn!(resource = %K::kind(&()), %error, "Kubernetes topology watch failed");
                        true
                    }
                };
                if retry_delay {
                    sleep(WATCH_RETRY).await;
                }
            }
        }
    }

    async fn list_snapshot<K, T>(api: &Api<K>, apply: fn(&mut T, K)) -> anyhow::Result<(T, String)>
    where
        K: Clone + DeserializeOwned + Debug,
        T: Default,
    {
        let mut entries = T::default();
        let mut params = ListParams::default().limit(LIST_PAGE_SIZE);
        let mut snapshot_version = None;
        loop {
            let list = timeout(REQUEST_TIMEOUT, api.list(&params)).await??;
            let version = resource_version(list.metadata.resource_version)?;
            if let Some(previous) = &snapshot_version {
                ensure!(
                    previous == &version,
                    "Kubernetes topology list resource version changed between pages"
                );
            }
            for item in list.items {
                apply(&mut entries, item);
            }
            params.continue_token = list.metadata.continue_.filter(|token| !token.is_empty());
            if params.continue_token.is_none() {
                return Ok((entries, version));
            }
            snapshot_version = Some(version);
        }
    }

    fn resource_version(version: Option<String>) -> anyhow::Result<String> {
        version
            .filter(|version| !version.is_empty() && version != "0")
            .context("missing Kubernetes topology resource version")
    }

    #[derive(Default)]
    struct Topology {
        nodes: Option<HashMap<String, String>>,
        pods: Option<PodLocations>,
    }

    fn apply_node(nodes: &mut HashMap<String, String>, node: Node) {
        let Some(name) = node.metadata.name else {
            return;
        };
        let zone = node
            .metadata
            .labels
            .and_then(|mut labels| labels.remove(ZONE_LABEL))
            .filter(|zone| !zone.is_empty() && zone.len() <= MAX_CLIENT_ZONE_BYTES);
        if let Some(zone) = zone {
            nodes.insert(name, zone);
        } else {
            nodes.remove(&name);
        }
    }

    fn delete_node(nodes: &mut HashMap<String, String>, node: Node) {
        if let Some(name) = node.metadata.name {
            nodes.remove(&name);
        }
    }

    #[derive(Default)]
    struct PodLocations {
        by_uid: HashMap<Arc<str>, PodLocation>,
        by_ip: HashMap<IpAddr, Vec<Arc<str>>>,
    }

    struct PodLocation {
        node: String,
        ips: Vec<IpAddr>,
    }

    impl PodLocations {
        fn delete(&mut self, pod: Pod) {
            if let Some(uid) = pod.metadata.uid {
                self.remove(&uid);
            }
        }

        fn node(&self, ip: IpAddr) -> Option<&str> {
            // IP reuse can briefly leave two Pods claiming one address. Wait
            // for a unique owner so event order cannot choose the wrong zone.
            let [uid] = self.by_ip.get(&ip)?.as_slice() else {
                return None;
            };
            Some(&self.by_uid.get(uid)?.node)
        }

        fn apply(&mut self, pod: Pod) {
            let Some(uid) = pod.metadata.uid else {
                return;
            };
            self.remove(&uid);
            let (Some(spec), Some(status)) = (pod.spec, pod.status) else {
                return;
            };
            if spec.host_network == Some(true)
                || pod.metadata.deletion_timestamp.is_some()
                || matches!(status.phase.as_deref(), Some("Succeeded" | "Failed"))
            {
                return;
            }
            let Some(node) = spec.node_name.filter(|name| !name.is_empty()) else {
                return;
            };
            let mut ips: Vec<_> = status
                .pod_ips
                .into_iter()
                .flatten()
                .map(|entry| entry.ip)
                .chain(status.pod_ip)
                .filter_map(|ip| ip.parse::<IpAddr>().ok())
                .map(|ip| ip.to_canonical())
                .filter(|ip| !ip.is_unspecified())
                .collect();
            ips.sort_unstable();
            ips.dedup();
            if !ips.is_empty() {
                let uid = Arc::<str>::from(uid);
                for &ip in &ips {
                    self.by_ip.entry(ip).or_default().push(Arc::clone(&uid));
                }
                self.by_uid.insert(uid, PodLocation { node, ips });
            }
        }

        fn remove(&mut self, uid: &str) {
            if let Some(location) = self.by_uid.remove(uid) {
                for ip in location.ips {
                    if let Entry::Occupied(mut entry) = self.by_ip.entry(ip) {
                        entry.get_mut().retain(|owner| owner.as_ref() != uid);
                        if entry.get().is_empty() {
                            entry.remove();
                        }
                    }
                }
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use axum::http::{Response, Uri};
        use serde_json::{json, Value};
        use talon_coordinator::MemoryStateStore;
        use talon_transport::{codec, ControlMessage};
        use tokio::io::AsyncWriteExt;
        use tokio::net::{TcpListener, TcpSocket};
        use tokio::sync::{mpsc, oneshot};

        use crate::tests::{observability_over, worker_identity};
        use crate::{handle_conn, ControlAccess, Coordinator};

        fn node(name: &str, zone: &str, version: &str) -> Value {
            json!({"metadata": {"name": name, "resourceVersion": version, "labels": {(ZONE_LABEL): zone}}})
        }

        fn pod(uid: &str, node: &str) -> Pod {
            serde_json::from_value(json!({
                "metadata": {"uid": uid}, "spec": {"nodeName": node, "containers": []},
                "status": {"podIP": "::ffff:127.0.0.1", "podIPs": [{"ip": "2001:db8::1"}]}
            }))
            .unwrap()
        }

        #[test]
        fn dual_stack_ip_reuse_is_ambiguous_until_the_old_uid_is_deleted() {
            let mut pods = PodLocations::default();
            let old = pod("old", "n1");
            let ipv4 = "127.0.0.1".parse().unwrap();
            let ipv6 = "2001:db8::1".parse().unwrap();
            pods.apply(old.clone());
            assert_eq!(pods.node(ipv4), Some("n1"));
            assert_eq!(pods.node(ipv6), Some("n1"));

            pods.apply(pod("new", "n2"));
            assert_eq!(pods.node(ipv4), None);
            pods.apply(old.clone());
            assert_eq!(pods.node(ipv4), None);
            pods.delete(old.clone());
            pods.delete(old);
            assert_eq!(pods.node(ipv4), Some("n2"));
            assert_eq!(pods.node(ipv6), Some("n2"));
        }

        type Reply = oneshot::Sender<Response<Body>>;

        async fn request(
            requests: &mut mpsc::UnboundedReceiver<(Uri, Reply)>,
            query: &str,
        ) -> Reply {
            let (uri, respond) = timeout(WATCH_RETRY + Duration::from_secs(1), requests.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(uri.path(), "/api/v1/nodes");
            assert_eq!(uri.query().unwrap().trim_start_matches('&'), query);
            respond
        }

        async fn watch(
            requests: &mut mpsc::UnboundedReceiver<(Uri, Reply)>,
            version: &str,
        ) -> Reply {
            request(
                requests,
                &format!(
                "watch=true&timeoutSeconds=30&allowWatchBookmarks=true&resourceVersion={version}"
            ),
            )
            .await
        }

        fn list(respond: Reply, version: &str, next: Option<&str>, items: &[Value]) {
            respond
                .send(Response::new(Body::from(
                    json!({
                        "apiVersion": "v1", "kind": "NodeList",
                        "metadata": {"resourceVersion": version, "continue": next}, "items": items
                    })
                    .to_string(),
                )))
                .unwrap();
        }

        fn events(respond: Reply) -> futures::channel::mpsc::UnboundedSender<io::Result<String>> {
            let (events, body) = futures::channel::mpsc::unbounded();
            respond
                .send(Response::new(Body::from_stream(body)))
                .unwrap();
            events
        }

        #[tokio::test(start_paused = true)]
        async fn watch_keeps_hints_during_clean_resume_and_relists_after_errors() {
            let cache = TopologyCache::default();
            let mut pods = PodLocations::default();
            pods.apply(pod("client", "n1"));
            let hint = || cache.zone("127.0.0.1".parse().unwrap());
            let (send, mut requests) = mpsc::unbounded_channel();
            let client = kube::Client::new(
                tower::service_fn(move |request: axum::http::Request<kube::client::Body>| {
                    let (reply, response) = oneshot::channel();
                    send.send((request.uri().clone(), reply)).unwrap();
                    response
                }),
                "default",
            );
            let mut tasks = JoinSet::new();
            tasks.spawn(cache.clone().watch(
                Api::all(client),
                |cache| &mut cache.nodes,
                apply_node,
                delete_node,
            ));

            list(
                request(&mut requests, "limit=500").await,
                "10",
                Some("next"),
                &[node("n1", "zone-a", "10")],
            );
            list(
                request(&mut requests, "limit=500&continue=next").await,
                "10",
                None,
                &[],
            );
            let initial = watch(&mut requests, "10").await;
            cache.0.write().unwrap().pods = Some(pods);
            assert_eq!(hint(), None);
            let updates = events(initial);
            updates
                .unbounded_send(Ok(format!(
                    "{}\n",
                    json!({
                        "type": "MODIFIED", "object": node("n1", "zone-b", "11")
                    })
                )))
                .unwrap();
            drop(updates);

            let resume = watch(&mut requests, "11").await;
            assert_eq!(hint().as_deref(), Some("zone-b"));
            let updates = events(resume);
            updates.unbounded_send(Ok(format!("{}\n", json!({
                "type": "ERROR", "object": {"status":"Failure", "message":"expired", "reason":"Expired", "code":410}
            })))).unwrap();
            let relist = request(&mut requests, "limit=500").await;
            assert_eq!(hint(), None);
            list(relist, "20", None, &[node("n1", "zone-c", "20")]);
            let resumed = watch(&mut requests, "20").await;
            assert_eq!(hint(), None);
            let updates = events(resumed);
            updates
                .unbounded_send(Ok(" ".repeat(MAX_WATCH_EVENT_BYTES + 1)))
                .unwrap();
            let _relist = request(&mut requests, "limit=500").await;
            assert_eq!(hint(), None);
            assert!(updates.is_closed());
            tasks.shutdown().await;
        }

        #[tokio::test]
        async fn discovery_echoes_schema_and_uses_the_accepted_peer_ip() {
            let affinity = ZoneAffinity::new(true);
            let mut pods = PodLocations::default();
            pods.apply(pod("client", "n1"));
            *affinity.topology.as_ref().unwrap().0.write().unwrap() = Topology {
                nodes: Some([("n1".into(), "zone-a".into())].into()),
                pods: Some(pods),
            };
            let coordinator = Coordinator::new(
                observability_over(Arc::new(MemoryStateStore::new()), "coordinator"),
                Duration::from_secs(30),
                affinity,
            );
            coordinator.observability.check_ready().await.unwrap();
            coordinator
                .observability
                .reconcile_membership(coordinator.service.membership())
                .await
                .unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            for (access, ip, zone) in [
                (ControlAccess::PublicOnly, "127.0.0.1", Some("zone-a")),
                (ControlAccess::PublicOnly, "127.0.0.2", None),
                (
                    ControlAccess::WorkerService(worker_identity("worker-1")),
                    "127.0.0.1",
                    Some("zone-a"),
                ),
            ] {
                let socket = TcpSocket::new_v4().unwrap();
                socket.bind(format!("{ip}:0").parse().unwrap()).unwrap();
                let mut client = socket
                    .connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (stream, peer) = listener.accept().await.unwrap();
                let server =
                    tokio::spawn(handle_conn(stream, coordinator.clone(), access, peer.ip()));
                for (id, schema) in [(1, 6), (2, 7)] {
                    let mut frame =
                        codec::encode_for_schema(id, &ControlMessage::MembershipQuery {}, schema)
                            .unwrap();
                    talon_transport::envelope::encode_namespace(
                        &mut frame,
                        &talon_core::NamespaceId::named("acme"),
                    )
                    .unwrap();
                    client.write_all(&frame).await.unwrap();
                    let (header, body) =
                        talon_transport::read_frame(&mut client, Duration::from_secs(3))
                            .await
                            .unwrap();
                    assert_eq!((header.request_id, header.version), (id, 3));
                    let reply = codec::decode_reply_parts(&header, &body, schema).unwrap();
                    let ControlMessage::MembershipList { view } = reply else {
                        panic!("{reply:?}")
                    };
                    assert_eq!(view.zone_affinity, schema == 7);
                    assert_eq!(
                        view.client_zone.as_deref(),
                        if schema == 7 { zone } else { None }
                    );
                    assert!(view.workers.is_empty());
                }
                drop(client);
                server.await.unwrap().unwrap();
            }
        }
    }
}
