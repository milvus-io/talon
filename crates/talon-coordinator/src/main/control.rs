use std::net::IpAddr;

use super::*;

#[derive(Clone)]
pub(super) enum ControlAccess {
    Legacy,
    PublicOnly,
    WorkerService(WorkloadIdentity),
}

impl ControlAccess {
    pub(super) fn allows(&self, worker_service: bool) -> bool {
        match self {
            Self::Legacy => true,
            Self::PublicOnly => !worker_service,
            Self::WorkerService(_) => worker_service,
        }
    }

    pub(super) fn allows_message(&self, message: &ControlMessage) -> bool {
        // Ownership GC reads the same ready-gated membership as public clients.
        // Permit this read on the authenticated Worker channel as well.
        if matches!(message, ControlMessage::MembershipQuery {}) {
            return true;
        }
        self.allows(matches!(
            message,
            ControlMessage::NodeStatusHeartbeat { .. }
        ))
    }

    pub(super) fn authorize(&self, message: &ControlMessage) -> Result<(), String> {
        let Self::WorkerService(identity) = self else {
            return Ok(());
        };
        match message {
            ControlMessage::NodeStatusHeartbeat { status } => {
                if status.cluster_id != identity.cluster_id() {
                    return Err("status cluster does not match authenticated worker".into());
                }
                validate_worker_node(
                    identity,
                    &status.node.id,
                    status.node.role,
                    "status heartbeat",
                )
            }
            _ => Ok(()),
        }
    }

    fn identity(&self) -> Option<&WorkloadIdentity> {
        match self {
            Self::WorkerService(identity) => Some(identity),
            _ => None,
        }
    }
}

fn validate_worker_node(
    identity: &WorkloadIdentity,
    node_id: &talon_core::NodeId,
    role: NodeRole,
    message: &str,
) -> Result<(), String> {
    if role != NodeRole::Worker {
        return Err(format!(
            "{message} role does not match authenticated worker"
        ));
    }
    validate_worker_node_id(identity, node_id, message)
}

fn validate_worker_node_id(
    identity: &WorkloadIdentity,
    node_id: &talon_core::NodeId,
    message: &str,
) -> Result<(), String> {
    if node_id.0 != identity.node_id() {
        return Err(format!(
            "{message} node ID does not match authenticated worker"
        ));
    }
    Ok(())
}

pub(super) async fn serve_worker_control(
    listener: TcpListener,
    channel: ControlTlsChannel,
    state: Arc<Coordinator>,
) -> anyhow::Result<()> {
    let conn_limit = talon_transport::ConnectionLimit::new(MAX_CONTROL_CONNECTIONS);
    let mut connections = tokio::task::JoinSet::new();
    let stopped = state.observability.shutdown().stopped();
    tokio::pin!(stopped);
    let result = loop {
        let accepted = tokio::select! {
            biased;
            _ = &mut stopped => break Ok(()),
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = completed { tracing::warn!(target: "talon_coordinator", %error, "worker control connection task failed"); }
                continue;
            }
            accepted = async {
                let permit = conn_limit.acquire().await;
                listener.accept().await.map(|v| (permit, v))
            } => accepted,
        };
        let (permit, (stream, peer)) = match accepted {
            Ok(value) => value,
            Err(error) => {
                state.observability.begin_shutdown();
                break Err(error.into());
            }
        };
        let channel = channel.clone();
        let state = Arc::clone(&state);
        connections.spawn(async move {
            let _permit = permit;
            let result: anyhow::Result<()> = async {
                let authenticated = tokio::select! {
                    biased;
                    _ = state.observability.shutdown().stopped() => return Ok(()),
                    result = channel.accept(stream) => result?,
                };
                handle_conn(
                    authenticated.stream,
                    state,
                    ControlAccess::WorkerService(authenticated.identity),
                    peer.ip(),
                )
                .await
            }
            .await;
            if let Err(error) = result {
                tracing::debug!(target: "talon_coordinator", %peer, %error, "worker mTLS connection ended");
            }
        });
    };
    drop(listener);
    while let Some(result) = connections.join_next().await {
        if let Err(error) = result {
            tracing::warn!(target: "talon_coordinator", %error, "worker control connection task failed during shutdown");
        }
    }
    result
}

pub(super) async fn handle_conn<S>(
    mut stream: S,
    state: Arc<Coordinator>,
    access: ControlAccess,
    peer_ip: IpAddr,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let stopped = state.observability.shutdown().stopped();
    tokio::pin!(stopped);
    let _connection = state.observability.metrics().track_connection();
    loop {
        let (header, schema, message, metadata) = match tokio::select! {
            biased;
            _ = &mut stopped => return Ok(()),
            frame = read_control(&mut stream) => frame,
        } {
            Ok(Some(frame)) => frame,
            Ok(None) => return Ok(()),
            Err(error) => {
                state.observability.metrics().record_protocol_error();
                return Err(error);
            }
        };
        let operation =
            talon_telemetry::Operation::server(metadata.context.as_ref(), metadata.read_id);
        let request_context = talon_transport::RequestContext {
            credential_broker: metadata.credential_broker,
        };
        let result: anyhow::Result<()> = request_context
            .scope(operation.scope(async {
                let allowed = access.allows_message(&message);
                let operation = talon_coordinator::ControlOperation::from_message(&message);
                let started = Instant::now();
                let mut reply = if !allowed {
                    ControlMessage::Ack {
                        ok: false,
                        detail: Some("message is not allowed on this control listener".into()),
                    }
                } else if let Err(error) = access.authorize(&message) {
                    tracing::warn!(
                        target: "talon_coordinator", identity = ?access.identity(),
                        %error,
                        "rejected worker control identity mismatch"
                    );
                    ControlMessage::Ack {
                        ok: false,
                        detail: Some(error),
                    }
                } else {
                    REQUEST_NAMESPACE
                        .scope(
                            metadata.namespace.clone().unwrap_or_default(),
                            state.dispatch(message),
                        )
                        .await
                };
                if let ControlMessage::MembershipList { view } = &mut reply {
                    state.zone_affinity.advertise(view, peer_ip);
                }
                let error = matches!(
                    &reply,
                    ControlMessage::Ack { ok: false, .. }
                        | ControlMessage::NodeStatusAck {
                            accepted: false,
                            ..
                        }
                );
                if error {
                    talon_telemetry::outcome("error");
                }
                state
                    .observability
                    .metrics()
                    .record_control(operation, error, started.elapsed());
                if matches!(operation, talon_coordinator::ControlOperation::Placement) {
                    state
                        .observability
                        .metrics()
                        .record_placement(error, started.elapsed());
                }
                let buffer = talon_transport::envelope::response_version(
                    codec::encode_reply_for_schema(header.request_id, reply, schema)?,
                    header.version,
                );
                stream.write_all(&buffer).await?;
                stream.flush().await?;
                Ok(())
            }))
            .await;
        operation.outcome(if result.is_ok() { "success" } else { "error" });
        result?;
    }
}

pub(super) async fn read_control<S>(
    stream: &mut S,
) -> anyhow::Result<
    Option<(
        FrameHeader,
        u16,
        ControlMessage,
        talon_transport::envelope::Metadata,
    )>,
>
where
    S: AsyncRead + Unpin,
{
    // Read one frame with the per-type size cap (control frames are capped at
    // 1 MiB, far below the 320 MiB data-plane max) enforced before allocation,
    // plus a read timeout, so a peer cannot pin a large buffer by advertising a
    // huge length and stalling (issue #111).
    let (header, payload) =
        match talon_transport::read_frame(stream, talon_transport::DEFAULT_READ_TIMEOUT).await {
            Ok(frame) => frame,
            Err(talon_transport::ReadFrameError::Eof) => return Ok(None),
            Err(error) => return Err(anyhow::anyhow!(error)),
        };
    let (schema, message, metadata) = codec::decode_request_parts(&header, &payload)?;
    Ok(Some((header, schema, message, metadata)))
}
