use super::*;

pub(super) fn spawn_revision_propagation(
    observability: Arc<CoordinatorObservability>,
    metadata: MetadataHandle,
    channel: ControlTlsChannel,
    policy: ObjectNamespacePolicy,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let Some(store) = metadata.get() else {
                continue;
            };
            if let Err(error) =
                propagate_mapping_revisions(&observability, store.as_ref(), &channel, &policy).await
            {
                tracing::warn!(target: "talon_coordinator", %error, "mapping revision propagation pass failed closed");
            }
        }
    })
}

async fn propagate_mapping_revisions(
    observability: &CoordinatorObservability,
    metadata: &dyn MetadataStore,
    channel: &ControlTlsChannel,
    policy: &ObjectNamespacePolicy,
) -> anyhow::Result<()> {
    let workers = observability.serving_workers().await?;
    let mut revisions = HashMap::<ObjectNamespace, MappingRevision>::new();
    let mut unavailable = HashSet::<ObjectNamespace>::new();

    for target in revision_targets(&workers, policy) {
        let status = &target.worker;
        let worker_id = status.node.id.0.as_str();
        let address = target.address.as_str();
        let namespace = &target.namespace;
        if unavailable.contains(namespace) {
            continue;
        }
        let revision = if let Some(revision) = revisions.get(namespace) {
            *revision
        } else {
            let namespace_id = MetadataNamespaceId::new(namespace.to_string())?;
            let revision = match metadata.mapping_revision(&namespace_id).await {
                Ok(revision) => revision,
                Err(error) => {
                    tracing::warn!(
                        target: "talon_coordinator", namespace = %namespace,
                        %error,
                        "mapping revision lookup failed closed"
                    );
                    unavailable.insert(namespace.clone());
                    continue;
                }
            };
            revisions.insert(namespace.clone(), revision);
            revision
        };
        let update = RevisionUpdate {
            cluster_id: observability.cluster_id(),
            coordinator_id: observability.node_id(),
            coordinator_incarnation: observability.incarnation_id(),
            namespace,
            revision,
        };
        let result = tokio::time::timeout(
            CONTROL_OPERATION_TIMEOUT,
            push_mapping_revision(channel, address, status, update),
        )
        .await;
        match result {
            Ok(Ok(ack_revision)) => tracing::debug!(
                target: "talon_coordinator", worker_id,
                namespace = %namespace,
                revision = ack_revision.get(),
                "worker acknowledged mapping revision"
            ),
            Ok(Err(error)) => tracing::warn!(
                target: "talon_coordinator", worker_id,
                namespace = %namespace,
                %error,
                "worker mapping revision update rejected"
            ),
            Err(_) => tracing::warn!(
                target: "talon_coordinator", worker_id,
                namespace = %namespace,
                "worker mapping revision update timed out"
            ),
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(super) struct RevisionTarget {
    pub(super) worker: talon_core::NodeStatus,
    pub(super) address: String,
    pub(super) namespace: ObjectNamespace,
}

pub(super) fn revision_targets(
    workers: &[talon_core::NodeStatus],
    policy: &ObjectNamespacePolicy,
) -> Vec<RevisionTarget> {
    workers
        .iter()
        .filter(|status| {
            status.node.role == NodeRole::Worker
                && status.health == NodeHealth::Healthy
                && status.ready
        })
        .flat_map(|status| {
            let worker_id = status.node.id.0.as_str();
            let address = policy.control_address(worker_id).map(str::to_owned);
            policy
                .grants(worker_id)
                .iter()
                .filter_map(move |namespace| {
                    address.as_ref().map(|address| RevisionTarget {
                        worker: status.clone(),
                        address: address.clone(),
                        namespace: namespace.clone(),
                    })
                })
        })
        .collect()
}

struct RevisionUpdate<'a> {
    cluster_id: &'a str,
    coordinator_id: &'a str,
    coordinator_incarnation: &'a str,
    namespace: &'a ObjectNamespace,
    revision: MappingRevision,
}

async fn push_mapping_revision(
    channel: &ControlTlsChannel,
    address: &str,
    worker: &talon_core::NodeStatus,
    update: RevisionUpdate<'_>,
) -> anyhow::Result<MappingRevision> {
    let mut authenticated = channel.connect(address).await?;
    if authenticated.identity.cluster_id() != update.cluster_id
        || authenticated.identity.node_id() != worker.node.id.0
    {
        anyhow::bail!("connected worker identity does not match authoritative membership");
    }
    let message = ControlMessage::MappingRevisionUpdate {
        cluster_id: update.cluster_id.to_owned(),
        namespace: update.namespace.to_string(),
        revision: update.revision.get(),
        coordinator_id: update.coordinator_id.to_owned(),
        coordinator_incarnation: update.coordinator_incarnation.to_owned(),
    };
    authenticated
        .stream
        .write_all(&codec::encode(0, &message)?)
        .await?;
    authenticated.stream.flush().await?;
    let reply = read_control_reply(&mut authenticated.stream).await?;
    validate_revision_ack(
        reply,
        &authenticated.identity,
        worker,
        update.cluster_id,
        update.namespace,
        update.revision,
    )
}

async fn read_control_reply<S>(stream: &mut S) -> anyhow::Result<ControlMessage>
where
    S: AsyncRead + Unpin,
{
    let (header, payload) = talon_transport::read_frame(stream, CONTROL_OPERATION_TIMEOUT)
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
    full.extend_from_slice(&header.encode());
    full.extend_from_slice(&payload);
    Ok(codec::decode(&full)?.1)
}

pub(super) fn validate_revision_ack(
    reply: ControlMessage,
    peer: &WorkloadIdentity,
    worker: &talon_core::NodeStatus,
    cluster_id: &str,
    namespace: &ObjectNamespace,
    requested: MappingRevision,
) -> anyhow::Result<MappingRevision> {
    let ControlMessage::MappingRevisionAck {
        cluster_id: ack_cluster,
        namespace: ack_namespace,
        revision,
        worker_id,
        worker_incarnation,
    } = reply
    else {
        anyhow::bail!("worker returned a non-revision acknowledgement");
    };
    if ack_cluster != cluster_id || peer.cluster_id() != cluster_id {
        anyhow::bail!("revision acknowledgement cluster mismatch");
    }
    if ack_namespace != namespace.to_string() {
        anyhow::bail!("revision acknowledgement namespace mismatch");
    }
    if worker_id != worker.node.id.0 || worker_id != peer.node_id() {
        anyhow::bail!("revision acknowledgement worker identity mismatch");
    }
    if worker_incarnation != worker.incarnation_id {
        anyhow::bail!("revision acknowledgement came from a stale worker incarnation");
    }
    let revision = MappingRevision::new(revision);
    if revision < requested {
        anyhow::bail!("worker acknowledged a revision below the requested fence");
    }
    Ok(revision)
}
