//! Execute pure Session actions against the connection and event queue.

use mqtt_proto::properties::Properties;
use mqtt_proto::{Packet, ProtocolVersion, ReasonCode};
use mqtt_session::{Action, CloseReason, SessionNotice};

use super::connection::Connection;
use crate::config::ClientConfig;
use crate::error::ClientError;
use crate::event::ClientEvent;

/// Apply a session action: send from the writer, emit events, or record publish acknowledgments.
pub(super) async fn apply_actions(
    conn: &mut Connection,
    actions: Vec<Action>,
    event_tx: &crate::event_queue::EventSender,
    cfg: &ClientConfig,
) -> Result<(), ClientError> {
    let persistence = conn.persistence.clone();
    for action in actions {
        match action {
            Action::Send(packet) => {
                conn.send_packet(packet).await?;
            }
            Action::Deliver(msg) => {
                event_tx.send(ClientEvent::Message(msg)).await?;
            }
            Action::Notify(SessionNotice::Published { packet_id, message }) => {
                event_tx
                    .send(ClientEvent::Published {
                        packet_id: packet_id.map(|id| id.0),
                        message,
                    })
                    .await?;
            }
            Action::Notify(SessionNotice::PublishRejected {
                packet_id,
                reason,
                reason_string,
            }) => {
                event_tx
                    .send(ClientEvent::PublishRejected {
                        packet_id: packet_id.0,
                        reason,
                        reason_string,
                    })
                    .await?;
            }
            Action::Close(reason) => {
                if cfg.protocol_version == ProtocolVersion::V5
                    && let Some(code) = close_reason_code(reason)
                {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(100),
                        conn.send_packet(Packet::Disconnect(mqtt_proto::Disconnect {
                            reason: code,
                            props: Properties::new(),
                        })),
                    )
                    .await;
                }
                return Err(ClientError::ProtocolViolation);
            }
            Action::Persist(record) => {
                crate::persistence::lock(&persistence)
                    .apply_record(&record)
                    .map_err(ClientError::Io)?;
            }
            Action::Notify(_) => {}
            _ => return Err(ClientError::ProtocolViolation),
        }
    }
    Ok(())
}

fn close_reason_code(reason: CloseReason) -> Option<ReasonCode> {
    match reason {
        CloseReason::Normal => None,
        CloseReason::KeepAliveTimeout => Some(ReasonCode::KeepAliveTimeout),
        CloseReason::ProtocolError => Some(ReasonCode::ProtocolError),
        CloseReason::ReceiveMaximumExceeded => Some(ReasonCode::ReceiveMaximumExceeded),
        CloseReason::TopicAliasInvalid => Some(ReasonCode::TopicAliasInvalid),
        CloseReason::OutboundQueueFull => Some(ReasonCode::QuotaExceeded),
        _ => Some(ReasonCode::UnspecifiedError),
    }
}
