//! Established connection state and its online select loop.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use mqtt_proto::properties::Properties;
use mqtt_proto::{Packet, ProtocolVersion};
use mqtt_session::session::{ControlKind, Event, Session};
use tokio::sync::{Notify, mpsc};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::actions::apply_actions;
use super::command::QueuedCommand;
use super::reconnect;
use super::subscriptions::PendingSubscriptions;
use crate::config::ClientConfig;
use crate::error::ClientError;
use crate::event::ClientEvent;
use crate::event_queue::EventSender;

mod commands;
mod packets;
mod publish;
mod subscriptions;

use commands::handle_command;

/// State for one connection (read/write halves split from the transport abstraction's boxed stream).
pub(super) struct Connection {
    pub(super) session: Session,
    pub(super) subscriptions: PendingSubscriptions,
    pub(super) write:
        FramedWrite<tokio::io::WriteHalf<Box<dyn mqtt_transport::Stream>>, mqtt_codec::MqttCodec>,
    pub(super) read:
        FramedRead<tokio::io::ReadHalf<Box<dyn mqtt_transport::Stream>>, mqtt_codec::MqttCodec>,
}

/// Run one connection until it closes; return `true` if the application requested shutdown (do not reconnect).
pub(super) async fn run_connection(
    conn: &mut Connection,
    cmd_rx: &mut mpsc::Receiver<QueuedCommand>,
    event_tx: &EventSender,
    cfg: &ClientConfig,
    notify: Arc<Notify>,
    offline: &mut reconnect::Offline,
) -> bool {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        if offline.replay(conn, event_tx, cfg).await.is_err() {
            return false;
        }
        tokio::select! {
            inbound = conn.read.next() => {
                if !handle_inbound(conn, inbound, event_tx, cfg).await {
                    return false;
                }
            }
            Some(cmd) = cmd_rx.recv() => {
                if !handle_command(conn, cmd.into_command(), event_tx, cfg, offline).await {
                    return false;
                }
            }
            _ = tick.tick() => {
                if !handle_tick(conn, event_tx, cfg).await {
                    return false;
                }
            }
            _ = notify.notified() => {
                // Wake the driver to handle this promptly (for example, to retry).
            }
        }
    }
}

async fn handle_inbound(
    conn: &mut Connection,
    inbound: Option<Result<Packet, mqtt_codec::CodecError>>,
    event_tx: &EventSender,
    cfg: &ClientConfig,
) -> bool {
    match inbound {
        Some(Ok(packet)) => {
            conn.session.record_inbound(std::time::Instant::now());
            let now = std::time::Instant::now();
            let actions = match packet {
                Packet::Disconnect(disconnect) if cfg.protocol_version == ProtocolVersion::V5 => {
                    notify_disconnected(event_tx, Some(disconnect.reason)).await;
                    return false;
                }
                Packet::Suback(ack) => {
                    let actions =
                        conn.session
                            .complete_control(ack.packet_id, ControlKind::Subscribe, now);
                    conn.subscriptions.complete(ack);
                    actions
                }
                Packet::Unsuback(ack) => {
                    let actions =
                        conn.session
                            .complete_control(ack.packet_id, ControlKind::Unsubscribe, now);
                    conn.subscriptions
                        .complete_unsubscribe(ack, cfg.protocol_version);
                    actions
                }
                packet => conn.session.handle(Event::Inbound(packet), now),
            };
            apply_or_disconnect(conn, actions, event_tx, cfg).await
        }
        Some(Err(error)) => {
            if matches!(error, mqtt_codec::CodecError::PacketTooLarge { .. })
                && cfg.protocol_version == ProtocolVersion::V5
            {
                let _ = conn
                    .send_packet(Packet::Disconnect(mqtt_proto::Disconnect {
                        reason: mqtt_proto::ReasonCode::PacketTooLarge,
                        props: Properties::new(),
                    }))
                    .await;
            }
            notify_disconnected(event_tx, None).await;
            false
        }
        None => {
            notify_disconnected(event_tx, None).await;
            false
        }
    }
}

async fn handle_tick(conn: &mut Connection, event_tx: &EventSender, cfg: &ClientConfig) -> bool {
    conn.subscriptions.prune();
    let now = std::time::Instant::now();
    let actions = conn.session.handle(Event::Tick, now);
    apply_or_disconnect(conn, actions, event_tx, cfg).await
}

async fn apply_or_disconnect(
    conn: &mut Connection,
    actions: Vec<mqtt_session::session::Action>,
    event_tx: &EventSender,
    cfg: &ClientConfig,
) -> bool {
    if apply_actions(conn, actions, event_tx, cfg).await.is_err() {
        notify_disconnected(event_tx, None).await;
        return false;
    }
    true
}

async fn notify_disconnected(
    event_tx: &EventSender,
    reason: Option<mqtt_proto::reason::ReasonCode>,
) {
    let _ = event_tx.send(ClientEvent::Disconnected { reason }).await;
}
