//! Retain publication state while connections and negotiated limits change.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use futures::SinkExt;
use mqtt_proto::properties::Properties;
use mqtt_proto::{Message, Packet, QoS, ReasonCode};
use mqtt_session::session::{Action, Event, Session};
use tokio::sync::{Notify, mpsc};

use super::actions::apply_actions;
use super::backoff::backoff;
use super::command::{Command, QueuedCommand};
use super::connection::{Connection, run_connection};
use super::handshake::connect_once;
use crate::config::ClientConfig;
use crate::error::ClientError;
use crate::event::{ClientEvent, PublishResult};

#[cfg(test)]
mod tests;

#[derive(Default)]
pub(super) struct Offline {
    messages: VecDeque<Message>,
    bytes: usize,
}

impl Offline {
    /// Classify an offline publication against QoS and configured queue bounds.
    fn decide(&self, message: &Message, cfg: &ClientConfig) -> Result<PublishResult, ClientError> {
        // QoS 0 has no acknowledgment state to replay, so only QoS 1/2 may wait offline.
        if message.qos == QoS::AtMostOnce {
            return Err(ClientError::NotConnected);
        }
        let bytes = message.buffered_size();
        if self.messages.len() >= cfg.offline_queue_max_entries
            || (self.bytes as u64).saturating_add(bytes as u64) > cfg.offline_queue_max_bytes
            || bytes > cfg.outbound_queue_max_bytes
            || cfg.outbound_queue_max_entries == 0
        {
            return Err(ClientError::OfflineQueueFull {
                max: cfg.offline_queue_max_entries,
            });
        }
        Ok(PublishResult::QueuedOffline)
    }

    fn command(&mut self, command: Option<Command>, cfg: &ClientConfig) -> bool {
        match command {
            Some(Command::Publish { message, reply }) => {
                let result = match self.decide(&message, cfg) {
                    Ok(result) => {
                        self.bytes += message.buffered_size();
                        self.messages.push_back(message);
                        Ok(result)
                    }
                    Err(error) => Err(error),
                };
                let _ = reply.send(result);
            }
            Some(Command::Subscribe { reply, .. } | Command::Unsubscribe { reply, .. }) => {
                let _ = reply.send(Err(ClientError::NotConnected));
            }
            None => return true,
        }
        false
    }

    pub(super) fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    pub(super) async fn replay(
        &mut self,
        conn: &mut Connection,
        events: &crate::event_queue::EventSender,
        cfg: &ClientConfig,
    ) -> Result<(), ClientError> {
        while self.messages.front().is_some_and(|message| {
            conn.session
                .server_capabilities()
                .validate_publish(message.qos, message.retain)
                .is_ok()
                && conn.session.can_accept(message)
        }) {
            let Some(message) = self.messages.pop_front() else {
                break;
            };
            self.bytes = self.bytes.saturating_sub(message.buffered_size());
            // The session owns the QoS exchange before writing, so it can resume it if this send fails.
            let actions = conn
                .session
                .handle(Event::Send(message), std::time::Instant::now());
            apply_actions(conn, actions, events, cfg).await?;
        }
        Ok(())
    }
}

/// Whether another attempt can plausibly succeed.
///
/// Authentication/identity rejections and protocol violations are terminal;
/// transport failures and server-unavailable responses reconnect.
fn retryable(error: &ClientError) -> bool {
    match error {
        // Only the broker's identity/authentication verdicts are terminal: a
        // transport error can surface as `ProtocolViolation`, which must still
        // reconnect (the connection may simply have been reset).
        ClientError::Rejected { reason } => !matches!(
            reason,
            ReasonCode::UnsupportedProtocolVersion
                | ReasonCode::ClientIdNotValid
                | ReasonCode::BadUserNamePassword
                | ReasonCode::NotAuthorized
                | ReasonCode::Banned
        ),
        _ => true,
    }
}

enum WaitOutcome {
    Retry,
    Stop,
}

async fn connect_while_serving_commands(
    cfg: &ClientConfig,
    previous: &mut Option<Session>,
    commands: &mut mpsc::Receiver<QueuedCommand>,
    offline: &mut Offline,
    initial: bool,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> Option<Result<(Connection, Vec<Action>), ClientError>> {
    let connecting = connect_once(cfg, previous);
    tokio::pin!(connecting);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => return None,
            result = &mut connecting => return Some(result),
            command = commands.recv(), if !initial => {
                if offline.command(command.map(QueuedCommand::into_command), cfg) {
                    return None;
                }
            }
        }
    }
}

async fn wait_before_retry(
    wait: Duration,
    cfg: &ClientConfig,
    commands: &mut mpsc::Receiver<QueuedCommand>,
    offline: &mut Offline,
    notify: &Notify,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> WaitOutcome {
    let delay = tokio::time::sleep(wait);
    tokio::pin!(delay);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => return WaitOutcome::Stop,
            _ = &mut delay => return WaitOutcome::Retry,
            _ = notify.notified() => return WaitOutcome::Retry,
            command = commands.recv() => {
                if offline.command(command.map(QueuedCommand::into_command), cfg) {
                    return WaitOutcome::Stop;
                }
            }
        }
    }
}

pub(super) async fn run_driver(
    cfg: Arc<ClientConfig>,
    mut commands: mpsc::Receiver<QueuedCommand>,
    events: crate::event_queue::EventSender,
    notify: Arc<Notify>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    auth: tokio::sync::watch::Sender<Option<super::connection::AuthRequests>>,
) {
    let mut previous = None;
    let mut offline = Offline::default();
    let mut attempt = 0u32;
    let mut initial = true;
    'driver: loop {
        if events.is_closed() {
            break;
        }
        let connected = match connect_while_serving_commands(
            &cfg,
            &mut previous,
            &mut commands,
            &mut offline,
            initial,
            &mut shutdown,
        )
        .await
        {
            Some(result) => result,
            None => break 'driver,
        };
        initial = false;
        match connected {
            Ok((mut conn, actions)) => {
                attempt = 0;
                // Requests submitted on a previous transport must never reach its successor.
                let (requests, auth_rx) = super::connection::AuthRequests::channel();
                auth.send_replace(Some(requests));
                let stopped = tokio::select! {
                    biased;
                    _ = shutdown.changed() => {
                        // Control interrupts blocked event delivery and socket writes in every protocol version.
                        let _ = tokio::time::timeout(Duration::from_millis(100), conn.write.send(Packet::Disconnect(mqtt_proto::packet::Disconnect {
                            reason: ReasonCode::Success, props: Properties::new(),
                        }))).await;
                        true
                    }
                    stopped = async {
                        let _ = events.send(ClientEvent::Connected).await;
                        apply_actions(&mut conn, actions, &events, &cfg)
                    .await
                    .is_ok()
                    && run_connection(&mut conn, &mut commands, &events, &cfg, notify.clone(), &mut offline, auth_rx).await
                    } => stopped,
                };
                auth.send_replace(None);
                if stopped {
                    break;
                }
                // Keep packet IDs and in-flight QoS state for connect_once to reconcile with CONNACK.
                previous = Some(conn.session);
            }
            Err(error) => {
                tracing::debug!(i18n_id = "cli-log-connect-failed", %error, "connect failed");
                if !retryable(&error) {
                    let failure = crate::event::ConnectFailure {
                        reason: match &error {
                            ClientError::Rejected { reason } => Some(*reason),
                            _ => None,
                        },
                        detail: error.to_string(),
                    };
                    // Best effort: a full event queue must not block shutdown.
                    let _ = events.try_send(ClientEvent::ConnectFailed(failure));
                    break;
                }
            }
        }
        let wait = backoff(attempt, cfg.reconnect_initial, cfg.reconnect_max);
        attempt = attempt.saturating_add(1);
        tracing::debug!(
            i18n_id = "cli-log-backoff",
            attempt,
            wait_ms = wait.as_millis() as u64,
            "reconnect backoff"
        );
        match wait_before_retry(
            wait,
            &cfg,
            &mut commands,
            &mut offline,
            &notify,
            &mut shutdown,
        )
        .await
        {
            WaitOutcome::Retry => {}
            WaitOutcome::Stop => break 'driver,
        }
    }
    let _ = events.try_send(ClientEvent::Disconnected { reason: None });
}
