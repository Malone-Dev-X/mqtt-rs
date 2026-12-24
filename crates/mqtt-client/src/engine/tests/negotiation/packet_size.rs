use super::*;

#[tokio::test]
async fn peer_limit_is_installed_before_retained_session_replay() {
    for present in [false, true] {
        let mut session = Session::new(SessionConfig::new(SessionRole::Client));
        session.handle(
            Event::Send(mqtt_proto::Message::new(
                TopicName::new("head").unwrap(),
                bytes::Bytes::from(vec![0; 64]),
                QoS::AtLeastOnce,
            )),
            std::time::Instant::now(),
        );
        let mut previous = Some(session);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ClientConfig::new(
            format!("mqtt://{}", listener.local_addr().unwrap()),
            "retained-size",
        )
        .protocol_version(ProtocolVersion::V5)
        .clean_start(false);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut peer = Framed::new(
                stream,
                mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
            );
            peer.next().await.unwrap().unwrap();
            peer.send(Packet::Connack(Connack {
                session_present: present,
                reason: ReasonCode::Success,
                props: [Property::MaximumPacketSize(16)].into_iter().collect(),
            }))
            .await
            .unwrap();
            peer
        });
        let (connection, actions) = connect_once(&config, &mut previous).await.unwrap();
        let _peer = server.await.unwrap();
        assert!(
            !actions
                .iter()
                .any(|a| matches!(a, Action::Send(Packet::Publish(_))))
        );
        assert_eq!(connection.write.encoder().outbound_max_packet_size(), 16);
        assert_eq!(
            connection.session.queued() + connection.session.outbound_inflight(),
            1
        );
    }
}

#[tokio::test]
async fn zero_connack_limit_is_a_protocol_violation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "zero-peer",
    )
    .protocol_version(ProtocolVersion::V5);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut peer = Framed::new(
            stream,
            mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
        );
        peer.next().await.unwrap().unwrap();
        peer.send(Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props: [Property::MaximumPacketSize(0)].into_iter().collect(),
        }))
        .await
        .unwrap();
    });
    let error = connect_once(&config, &mut None).await.err();
    assert!(
        matches!(error, Some(ClientError::ProtocolViolation)),
        "{error:?}"
    );
    server.await.unwrap();
}
