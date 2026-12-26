//! Publication admission precedes session ownership and transport effects.

use mqtt_proto::{Message, QoS};
use tokio::sync::oneshot;

use super::*;
use crate::error::ClientError;
use crate::event::PublishResult;

pub(super) async fn publish(
    conn: &mut Connection,
    msg: Message,
    reply: oneshot::Sender<Result<PublishResult, ClientError>>,
    event_tx: &EventSender,
    cfg: &ClientConfig,
    offline: &mut reconnect::Offline,
) -> bool {
    if let Err(reason) = conn
        .session
        .server_capabilities()
        .validate_publish(msg.qos, msg.retain)
    {
        let _ = reply.send(Err(ClientError::UnsupportedByServer { reason }));
        return true;
    }
    let qos = msg.qos;
    if let Err(error) = conn.session.validate_outbound(&msg) {
        let _ = reply.send(Err(error.into()));
        return true;
    }
    if !offline.is_empty() || !conn.session.can_accept(&msg) {
        let _ = reply.send(Err(ClientError::OutboundQueueFull {
            max: cfg.outbound_queue_max_entries,
        }));
        return true;
    }
    if qos != QoS::AtMostOnce {
        let persisted = crate::persistence::lock(&conn.persistence).push_offline(&msg);
        if let Err(error) = persisted {
            let _ = reply.send(Err(error.into()));
            super::notify_disconnected(event_tx, None).await;
            return false;
        }
    }
    let actions = conn
        .session
        .handle(Event::Send(msg), std::time::Instant::now());
    match apply_actions(conn, actions, event_tx, cfg).await {
        Ok(()) => {
            let _ = reply.send(Ok(PublishResult::Sent));
            true
        }
        Err(error) => {
            // QoS 1/2 already entered Session and will be recovered there.
            let result = if qos == QoS::AtMostOnce {
                Err(error)
            } else {
                Ok(PublishResult::QueuedOffline)
            };
            let _ = reply.send(result);
            false
        }
    }
}
