//! Validation precedes control-ID reservation and pending-reply registration.

use mqtt_proto::packet::{SubRequest, Subscribe, SubscribeOptions, Unsubscribe};
use mqtt_proto::{Property, TopicFilter};
use tokio::sync::oneshot;

use super::*;
use crate::error::ClientError;

pub(super) async fn subscribe(
    conn: &mut Connection,
    filter: TopicFilter,
    options: SubscribeOptions,
    reply: oneshot::Sender<Result<(), ClientError>>,
    event_tx: &EventSender,
    cfg: &ClientConfig,
) -> bool {
    if let Err(reason) = conn
        .session
        .server_capabilities()
        .validate_subscribe(&filter, &options)
    {
        let _ = reply.send(Err(ClientError::UnsupportedByServer { reason }));
        return true;
    }
    let props = if cfg.protocol_version == ProtocolVersion::V5 {
        options
            .subscription_id
            .map(Property::SubscriptionIdentifier)
            .into_iter()
            .collect()
    } else {
        Properties::new()
    };
    let mut packet = Subscribe {
        packet_id: mqtt_proto::PacketId(1),
        requests: vec![SubRequest {
            filter: filter.clone(),
            options,
        }],
        props,
    };
    if let Err(error) = conn.validate_packet(&Packet::Subscribe(packet.clone())) {
        let _ = reply.send(Err(error));
        return true;
    }
    let Some(packet_id) =
        conn.subscriptions
            .register(&mut conn.session, filter.clone(), options, reply)
    else {
        return true;
    };
    packet.packet_id = packet_id;
    if let Err(error) = conn.send_packet(Packet::Subscribe(packet)).await {
        conn.subscriptions.fail(packet_id, error);
        notify_disconnected(event_tx, None).await;
        return false;
    }
    true
}

pub(super) async fn unsubscribe(
    conn: &mut Connection,
    filter: TopicFilter,
    reply: oneshot::Sender<Result<(), ClientError>>,
    event_tx: &EventSender,
) -> bool {
    let mut packet = Unsubscribe {
        packet_id: mqtt_proto::PacketId(1),
        filters: vec![filter.clone()],
        props: Properties::new(),
    };
    if let Err(error) = conn.validate_packet(&Packet::Unsubscribe(packet.clone())) {
        let _ = reply.send(Err(error));
        return true;
    }
    let Some(packet_id) =
        conn.subscriptions
            .register_unsubscribe(&mut conn.session, filter.clone(), reply)
    else {
        return true;
    };
    packet.packet_id = packet_id;
    if let Err(error) = conn.send_packet(Packet::Unsubscribe(packet)).await {
        conn.subscriptions.fail(packet_id, error);
        notify_disconnected(event_tx, None).await;
        return false;
    }
    true
}
