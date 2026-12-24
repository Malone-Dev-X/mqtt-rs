use super::*;

#[tokio::test]
async fn connack_advertises_the_independent_decoder_limit() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    for max in [None, Some(16)] {
        let connect = max.map_or_else(
            || Connect::new(ProtocolVersion::V5, "size"),
            |max| request("size", max),
        );
        let (mut peer, task) = open(&shared, connect).await;
        let packet = next(&mut peer).await;
        assert!(
            matches!(packet, Some(Packet::Connack(_))),
            "unexpected handshake packet: {packet:?}"
        );
        let Some(Packet::Connack(ack)) = packet else {
            continue;
        };
        assert_eq!(ack.reason, ReasonCode::Success);
        assert_eq!(
            ack.props.get(PropertyId::MaximumPacketSize),
            Some(&Property::MaximumPacketSize(1_048_576))
        );
        drop(peer);
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn zero_connect_limit_is_rejected_before_admission() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (mut peer, task) = open(&shared, request("zero", 0)).await;
    assert!(next(&mut peer).await.is_none());
    assert!(task.await.unwrap().is_err());
    assert!(shared.registry.is_empty());
}

#[tokio::test]
async fn unfit_connack_preserves_the_existing_connection_and_stored_session() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (mut old, old_task) = open(&shared, request("size", 16)).await;
    next(&mut old).await.unwrap();
    shared
        .sessions
        .save_session(&StoredSession::new("size", false).principal("anonymous"))
        .unwrap();
    let (mut peer, task) = open(&shared, request("size", 2)).await;
    assert!(next(&mut peer).await.is_none());
    assert!(task.await.unwrap().is_err());
    assert!(shared.sessions.load_session("size").unwrap().is_some());
    old.send(Packet::Pingreq).await.unwrap();
    assert!(matches!(next(&mut old).await, Some(Packet::Pingresp)));
    drop(old);
    old_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn mqtt3_receive_violation_closes_without_a_disconnect_packet() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    for version in [ProtocolVersion::V31, ProtocolVersion::V311] {
        let (mut peer, task) = open(&shared, Connect::new(version, "size")).await;
        next(&mut peer).await.unwrap();
        peer.send(Packet::Publish(Publish::new(
            TopicName::new("t").unwrap(),
            Bytes::from(vec![0; 1_048_576]),
            QoS::AtMostOnce,
        )))
        .await
        .unwrap();
        assert!(next(&mut peer).await.is_none());
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn inbound_oversize_sends_a_fitting_disconnect() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (mut peer, task) = open(&shared, request("size", 16)).await;
    next(&mut peer).await.unwrap();
    peer.send(Packet::Publish(Publish::new(
        TopicName::new("t").unwrap(),
        Bytes::from(vec![0; 1_048_576]),
        QoS::AtMostOnce,
    )))
    .await
    .unwrap();
    assert!(
        matches!(next(&mut peer).await, Some(Packet::Disconnect(d)) if d.reason == ReasonCode::PacketTooLarge)
    );
    drop(peer);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn mandatory_suback_that_cannot_fit_closes_without_a_partial_response() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (mut peer, task) = open(&shared, request("size", 16)).await;
    next(&mut peer).await.unwrap();
    peer.send(Packet::Subscribe(mqtt_proto::Subscribe {
        packet_id: PacketId(1),
        requests: (0..16)
            .map(|i| mqtt_proto::SubRequest {
                filter: TopicFilter::new(format!("s/{i}")).unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            })
            .collect(),
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert!(next(&mut peer).await.is_none());
    assert!(task.await.unwrap().is_err());
}

#[tokio::test]
async fn diagnostics_are_trimmed_without_losing_acknowledgment_entries() {
    let (writer, reader) = tokio::io::duplex(128);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    codec.set_outbound_max_packet_size(7);
    let mut writer = tokio_util::codec::FramedWrite::new(writer, codec);
    super::super::super::actions::send_packet(
        &mut writer,
        Packet::Suback(mqtt_proto::Suback {
            packet_id: PacketId(2),
            entries: vec![
                mqtt_proto::SubackEntry {
                    reason: ReasonCode::GrantedQoS1,
                },
                mqtt_proto::SubackEntry {
                    reason: ReasonCode::NotAuthorized,
                },
            ],
            props: [
                Property::ReasonString("long reason".into()),
                Property::UserProp(mqtt_proto::UserProperty::new("a", "b").unwrap()),
            ]
            .into_iter()
            .collect(),
        }),
    )
    .await
    .unwrap();
    let mut peer = Framed::new(reader, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let packet = next(&mut peer).await;
    assert!(
        matches!(packet, Some(Packet::Suback(_))),
        "unexpected response: {packet:?}"
    );
    let Some(Packet::Suback(ack)) = packet else {
        return;
    };
    assert_eq!(
        ack.entries.iter().map(|e| e.reason).collect::<Vec<_>>(),
        [ReasonCode::GrantedQoS1, ReasonCode::NotAuthorized]
    );
    assert!(ack.props.is_empty());
}
