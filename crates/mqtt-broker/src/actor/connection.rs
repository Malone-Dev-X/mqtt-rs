//! Connection setup, session recovery, and disconnect orchestration.

use mqtt_codec::MqttCodec;
use mqtt_proto::packet::Connack;
use mqtt_proto::properties::Properties;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::{Packet, ProtocolVersion};
use mqtt_router::RecipientBuffers;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::codec::FramedWrite;
use tracing::{info, instrument};

use super::actions::{apply_with_acl, send_packet};
use super::admission::{Admission, admit};
use super::authentication::Reauthentication;
use super::connection_loop::{ConnEnd, ConnectionContext, actor_loop};
use super::handshake::{build_session, read_connect};
use super::lifecycle::{cleanup, resolve_session, restore_subscriptions, session_expiry_interval};
use super::persistence::restore_exchanges;
use super::will::{publish_will, resolve_pending_will, will_delay_interval};
use crate::auth::{Acl, Authenticator};
use crate::broker_shared::BrokerShared;
use crate::error::{BrokerError, BrokerProtocolError};
use crate::metrics;
use crate::registry::{ConnCmd, ConnectionClose, ConnectionHandle, DeliveryQueue};

/// Connection actor entry point.
pub async fn run_connection(
    stream: Box<dyn mqtt_transport::Stream>,
    remote: String,
    shared: Arc<BrokerShared>,
) -> Result<(), BrokerError> {
    let (auth, acl) = shared.listener_security(None);
    super::will::recover(&shared).await?;
    run_pending(stream, remote, shared, None, auth, acl).await
}

#[instrument(name = "mqtt.connection", skip_all, fields(client_id = tracing::field::Empty, remote = %remote))]
pub(super) async fn run_pending(
    stream: Box<dyn mqtt_transport::Stream>,
    remote: String,
    shared: Arc<BrokerShared>,
    pending: Option<tokio::sync::OwnedSemaphorePermit>,
    auth: Arc<dyn Authenticator>,
    acl: Arc<dyn Acl>,
) -> Result<(), BrokerError> {
    let (rd, wr) = tokio::io::split(stream);
    let connect_result = tokio::select! {
        biased;
        _ = shared.stopping() => return Ok(()),
        result = read_connect(
            rd,
            shared.config.connect_timeout,
            &remote,
            shared.config.max_packet_size,
        ) => result,
    };
    let (mut read, connect) = match connect_result {
        Ok(connected) => connected,
        Err(error) => {
            if matches!(
                error,
                BrokerError::Protocol(BrokerProtocolError::UnsupportedProtocolVersion)
            ) {
                // Protocol level could not select a dialect, so use the pre-v5 CONNACK
                // wire shape (return code 0x01), matching Mosquitto for unknown levels.
                let mut write = FramedWrite::new(
                    wr,
                    MqttCodec::new(ProtocolVersion::V311, shared.config.max_packet_size),
                );
                let _ = tokio::time::timeout(
                    Duration::from_millis(100),
                    send_packet(
                        &mut write,
                        Packet::Connack(Connack {
                            session_present: false,
                            reason: ReasonCode::UnsupportedProtocolVersion,
                            props: Properties::new(),
                        }),
                    ),
                )
                .await;
            }
            return Err(error);
        }
    };
    let version = connect.protocol_version;
    let mut write = FramedWrite::new(wr, MqttCodec::new(version, shared.config.max_packet_size));
    let Admission {
        identity,
        lease,
        slot: _slot,
        mut connack,
    } = admit(
        &shared, &connect, &remote, &mut read, &mut write, &auth, &acl,
    )
    .await?;
    // The authenticated connection now owns an active slot instead of a handshake slot.
    drop(pending);
    let client_id = identity.client_id.clone();
    tracing::Span::current().record("client_id", tracing::field::display(&client_id));

    // Resolve the session: active takeover, persistent-session recovery, and Session Expiry checks.
    let session_present = resolve_session(
        shared.as_ref(),
        &client_id,
        connect.clean_start,
        version,
        &connect,
    )
    .await?;
    resolve_pending_will(&shared, &client_id, session_present).await?;
    // Capture the Session Expiry interval for this connection; use it to set the expiry anchor on disconnect.
    let mut session_expiry = session_expiry_interval(&connect.props, version);

    let (cmd_tx, cmd_rx) = mpsc::channel::<ConnCmd>(shared.config.outbound_queue);
    let (delivery_queue, delivery_consumer) = DeliveryQueue::new(
        shared.config.outbound_queue,
        shared.config.outbound_queue_max_bytes,
        shared.config.overflow_policy,
    );
    let mut handle = ConnectionHandle::new(
        cmd_tx.clone(),
        identity.principal.clone(),
        if version == ProtocolVersion::V5 {
            session_expiry > 0
        } else {
            !connect.clean_start
        },
    )
    .with_delivery_byte_limit(shared.config.outbound_queue_max_bytes)
    .with_outbound_limit(version, write.encoder().outbound_max_packet_size())
    .with_delivery_queue(delivery_queue);
    let generation =
        super::ownership::bind(&shared, &identity, session_present, handle.persistent).await?;
    handle = handle.with_generation(generation);
    let _completion = handle.completion(&shared.registry, &client_id);
    let mut control = handle.control();
    if *shared.shutdown.borrow() {
        handle.shutdown();
    }
    shared.registry.register(&client_id, handle);
    let mut session = build_session(shared.as_ref(), &connect);
    session.record_inbound(std::time::Instant::now());

    let end = async {
    tokio::time::timeout(shared.config.connect_timeout, async {
    {
        // Subscription snapshot restore does a blocking `load_session`; run it off the worker.
        let off = shared.off.clone();
        let shared2 = Arc::clone(&shared);
        let identity2 = identity.clone();
        let acl2 = Arc::clone(&acl);
        off.run(move || {
            restore_subscriptions(shared2.as_ref(), &identity2, session_present, &acl2)
        })
        .await?;
    }
    let actions = if session_present {
        restore_exchanges(shared.as_ref(), &client_id, &mut session).await?
    } else { Vec::new() };
    connack.session_present = session_present;
    send_packet(&mut write, Packet::Connack(connack)).await?;

    // Persistent session: replay the offline outbound queue and in-flight messages after a crash.
    if session_present {
        apply_with_acl(
            actions,
            super::actions::ApplyInput {
                shared: &shared,
                client_id: &client_id,
                identity: &identity,
                acl: &acl,
            },
            &mut write,
            &mut RecipientBuffers::new(),
            &mut session,
        )
        .await?;
    }
    Ok::<(), BrokerError>(())
        }).await.map_err(|_| BrokerError::Protocol(crate::error::BrokerProtocolError::SessionSetupTimeout))??;
    drop(lease);
    metrics::set_gauge("mqtt_active_connections", shared.registry.len() as f64);
    info!(i18n_id = "cli-log-connected", remote, client_id = %client_id, "connected");

    tokio::select! {
        biased;
        close = control.wait() => {
            let (reason, end) = match close {
                ConnectionClose::Disconnect(reason) => (ReasonCode::from_u8(reason).unwrap_or(ReasonCode::UnspecifiedError), ConnEnd::Abnormal),
                ConnectionClose::Shutdown => (ReasonCode::ServerShuttingDown, ConnEnd::ServerShutdown),
            };
            if version == ProtocolVersion::V5 {
                let _ = tokio::time::timeout(std::time::Duration::from_millis(100), send_packet(&mut write,
                    Packet::Disconnect(mqtt_proto::packet::Disconnect {
                        reason, props: mqtt_proto::properties::Properties::new(),
                    }),
                )).await;
            }
            Ok(end)
        }
        result = actor_loop(
        &mut read,
        &mut write,
        session,
        cmd_rx,
        delivery_consumer,
        ConnectionContext {
            shared: shared.clone(),
            auth: Arc::clone(&auth),
            acl: Arc::clone(&acl),
            client_id: client_id.clone(),
            identity: identity.clone(),
            version,
            session_expiry: &mut session_expiry,
            authentication: Reauthentication::new(&connect),
        },
        ) => result,
    }
    }.await;

    let cleanup_result = cleanup(
        shared.as_ref(),
        &client_id,
        &cmd_tx,
        if version == ProtocolVersion::V5 {
            session_expiry == 0
        } else {
            connect.clean_start
        },
        session_expiry,
    )
    .await;
    let will = connect.will.clone();
    let will_delay = will
        .as_ref()
        .map_or(0, |will| will_delay_interval(&will.props, version))
        .min(session_expiry);
    match end {
        Ok(ConnEnd::Abnormal) => {
            // Publish the Will after an abnormal disconnect (peer close, read error, slow consumer, takeover, or KeepAlive timeout).
            publish_will(&shared, &identity, &acl, &will, will_delay).await?;
        }
        Ok(_) => {} // Normal DISCONNECT or server shutdown: suppress the Will.
        Err(e) => {
            // A transport error also counts as an abnormal disconnect.
            publish_will(&shared, &identity, &acl, &will, will_delay).await?;
            return Err(e);
        }
    }
    cleanup_result?;
    Ok(())
}
