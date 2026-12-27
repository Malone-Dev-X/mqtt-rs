//! Execute pure Session actions against the connection and event queue.

use mqtt_session::{Action, SessionNotice};

use super::connection::Connection;
use crate::config::ClientConfig;
use crate::error::ClientError;
use crate::event::ClientEvent;

/// Apply a session action: send from the writer, emit events, or record publish acknowledgments.
pub(super) async fn apply_actions(
    conn: &mut Connection,
    actions: Vec<Action>,
    event_tx: &crate::event_queue::EventSender,
    _cfg: &ClientConfig,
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
            Action::Close(_) => return Err(ClientError::ProtocolViolation),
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
