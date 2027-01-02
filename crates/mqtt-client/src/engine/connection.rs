//! Established connection state and its online select loop.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use mqtt_proto::properties::Properties;
use mqtt_proto::{Packet, ProtocolVersion};
use mqtt_session::{ControlKind, Event, Session};
use tokio::sync::{Notify, mpsc};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::actions::apply_actions;
use super::command::QueuedCommand;
use super::reconnect;
use super::subscriptions::{PendingAction, PendingSubscriptions};
use crate::config::ClientConfig;
use crate::error::ClientError;
use crate::event::ClientEvent;
use crate::event_queue::EventSender;
use crate::persistence::PersistenceHandle;

mod commands;
mod packets;
mod publish;
mod reauthentication;
mod subscriptions;

use commands::handle_command;
use reauthentication::{Exchange, Reply};

pub(super) use reauthentication::AuthRequests;

/// State for one connection (read/write halves split from the transport abstraction's boxed stream).
pub(super) struct Connection {
    pub(super) session: Session,
    pub(super) subscriptions: PendingSubscriptions,
    pub(super) persistence: PersistenceHandle,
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
    mut requests: mpsc::Receiver<Reply>,
) -> bool {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut exchange = None;
    loop {
        let deadline = exchange.as_ref().map(Exchange::deadline);
        let step = async {
            if offline.replay(conn, event_tx, cfg).await.is_err() {
                return false;
            }
            tokio::select! {
                Some(reply) = requests.recv() => {
                    if !reauthentication::start(conn, cfg, &mut exchange, reply).await {
                        notify_disconnected(event_tx, None).await;
                        return false;
                    }
                }
                inbound = conn.read.next() => return handle_inbound(conn, inbound, event_tx, cfg, &mut exchange).await,
                Some(cmd) = cmd_rx.recv() => return handle_command(conn, cmd.into_command(), event_tx, cfg, offline).await,
                _ = tick.tick() => return handle_tick(conn, event_tx, cfg).await,
                _ = notify.notified() => ()
            }
            true
        };
        if let Some(deadline) = deadline {
            match tokio::time::timeout_at(deadline, step).await {
                Ok(true) => (),
                Ok(false) => return false,
                Err(_) => {
                    reauthentication::complete(
                        &mut exchange,
                        Err(ClientError::ReauthenticationTimeout),
                    );
                    notify_disconnected(event_tx, None).await;
                    return false;
                }
            }
        } else if !step.await {
            return false;
        }
    }
}

async fn handle_inbound(
    conn: &mut Connection,
    inbound: Option<Result<Packet, mqtt_codec::CodecError>>,
    event_tx: &EventSender,
    cfg: &ClientConfig,
    exchange: &mut Option<Exchange<'_>>,
) -> bool {
    match inbound {
        Some(Ok(packet)) => {
            conn.session.record_inbound(std::time::Instant::now());
            let now = std::time::Instant::now();
            let actions = match packet {
                Packet::Auth(auth) => {
                    if reauthentication::receive(conn, exchange, auth).await {
                        return true;
                    }
                    notify_disconnected(event_tx, None).await;
                    return false;
                }
                Packet::Disconnect(disconnect) if cfg.protocol_version == ProtocolVersion::V5 => {
                    reauthentication::complete(
                        exchange,
                        Err(ClientError::ReauthenticationRejected {
                            reason: disconnect.reason,
                        }),
                    );
                    notify_disconnected(event_tx, Some(disconnect.reason)).await;
                    return false;
                }
                Packet::Suback(ack) => {
                    let actions =
                        conn.session
                            .complete_control(ack.packet_id, ControlKind::Subscribe, now);
                    if !complete_subscription(conn, ack) {
                        notify_disconnected(event_tx, None).await;
                        return false;
                    }
                    actions
                }
                Packet::Unsuback(ack) => {
                    let actions =
                        conn.session
                            .complete_control(ack.packet_id, ControlKind::Unsubscribe, now);
                    if !complete_unsubscription(conn, ack, cfg.protocol_version) {
                        notify_disconnected(event_tx, None).await;
                        return false;
                    }
                    actions
                }
                packet => conn.session.handle(Event::Inbound(packet), now),
            };
            apply_or_disconnect(conn, actions, event_tx, cfg).await
        }
        Some(Err(error)) => {
            let io_error = matches!(&error, mqtt_codec::CodecError::Io(_));
            let failure = if io_error {
                ClientError::NotConnected
            } else {
                ClientError::ProtocolViolation
            };
            reauthentication::complete(exchange, Err(failure));
            if !io_error && cfg.protocol_version == ProtocolVersion::V5 {
                let _ = tokio::time::timeout(
                    Duration::from_millis(100),
                    conn.send_packet(Packet::Disconnect(mqtt_proto::Disconnect {
                        reason: error.v5_reason(),
                        props: Properties::new(),
                    })),
                )
                .await;
            }
            notify_disconnected(event_tx, None).await;
            false
        }
        None => {
            reauthentication::complete(exchange, Err(ClientError::NotConnected));
            notify_disconnected(event_tx, None).await;
            false
        }
    }
}

fn complete_subscription(conn: &mut Connection, ack: mqtt_proto::packet::Suback) -> bool {
    let completion = conn.subscriptions.complete(ack);
    complete_control(conn, completion)
}

fn complete_unsubscription(
    conn: &mut Connection,
    ack: mqtt_proto::packet::Unsuback,
    version: ProtocolVersion,
) -> bool {
    let completion = conn.subscriptions.complete_unsubscribe(ack, version);
    complete_control(conn, completion)
}

fn complete_control(
    conn: &Connection,
    completion: Option<super::subscriptions::Completion>,
) -> bool {
    let Some(mut completion) = completion else {
        return true;
    };
    if completion.result.is_ok() {
        let saved = match &completion.action {
            Some(PendingAction::Subscribe { filter, options }) => {
                crate::persistence::lock(&conn.persistence)
                    .set_subscription(filter.clone(), *options)
            }
            Some(PendingAction::Unsubscribe { filter }) => {
                crate::persistence::lock(&conn.persistence).remove_subscription(filter)
            }
            None => Ok(()),
        };
        if let Err(error) = saved {
            completion.result = Err(error.into());
        }
    }
    let failed_restore = completion.reply.is_none() && completion.result.is_err();
    if let Some(reply) = completion.reply {
        let _ = reply.send(completion.result);
    }
    !failed_restore
}

async fn handle_tick(conn: &mut Connection, event_tx: &EventSender, cfg: &ClientConfig) -> bool {
    conn.subscriptions.prune();
    let now = std::time::Instant::now();
    let actions = conn.session.handle(Event::Tick, now);
    apply_or_disconnect(conn, actions, event_tx, cfg).await
}

async fn apply_or_disconnect(
    conn: &mut Connection,
    actions: Vec<mqtt_session::Action>,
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
