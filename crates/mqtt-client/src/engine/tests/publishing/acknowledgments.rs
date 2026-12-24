use super::*;

#[tokio::test]
async fn negative_puback_is_not_reported_as_success() {
    let (client, mut peer, mut events) = connected_peer(ProtocolVersion::V5).await;
    let id = publish(&client, &mut peer, QoS::AtLeastOnce).await;
    let mut props = Properties::new();
    props
        .insert(mqtt_proto::properties::Property::ReasonString(
            "publish denied".into(),
        ))
        .unwrap();

    peer.send(Packet::Puback(Puback {
        packet_id: id,
        reason: ReasonCode::NotAuthorized,
        props,
    }))
    .await
    .unwrap();

    let event = timeout(Duration::from_secs(2), events.recv())
        .await
        .expect("negative PUBACK did not emit a failure event");
    assert!(matches!(
        event,
        Some(ClientEvent::PublishRejected {
            packet_id,
            reason: ReasonCode::NotAuthorized,
            reason_string: Some(ref detail),
        }) if packet_id == id.0 && detail == "publish denied"
    ));
}

#[tokio::test]
async fn wrong_stage_puback_disconnects_client_without_publication_success() {
    let (_client, mut peer, mut events) = connected_peer(ProtocolVersion::V5).await;
    let id = publish(&_client, &mut peer, QoS::ExactlyOnce).await;

    peer.send(Packet::Puback(Puback {
        packet_id: id,
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();

    let event = timeout(Duration::from_secs(2), events.recv())
        .await
        .expect("wrong-stage PUBACK did not close the connection");
    assert!(matches!(event, Some(ClientEvent::Disconnected { .. })));
}
