use super::*;
use mqtt_proto::packet::Connack;
use tokio::net::TcpListener;
use tokio_util::codec::Framed;

async fn accept(listener: &TcpListener, props: Properties) -> peer::Peer {
    let (stream, _) = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    assert!(matches!(peer::next(&mut peer).await, Packet::Connect(_)));
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props,
    }))
    .await
    .unwrap();
    peer
}

async fn connected(events: &mut crate::EventReceiver) {
    while !matches!(
        timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap(),
        ClientEvent::Connected
    ) {}
}

#[tokio::test]
async fn capabilities_offline_replay_waits_for_a_compatible_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "offline-capabilities",
    )
    .protocol_version(ProtocolVersion::V5)
    .keep_alive(0);
    config.reconnect_initial = Duration::from_millis(10);
    let (client, mut events) = Client::connect(config).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    drop(stream);
    for (topic, retain) in [("first", true), ("second", false)] {
        assert_eq!(
            client
                .publish(topic, b"data", QoS::AtLeastOnce, retain)
                .await
                .unwrap(),
            PublishResult::QueuedOffline
        );
    }
    let props = [Property::RetainAvailable(false)].into_iter().collect();
    let mut peer = accept(&listener, props).await;
    connected(&mut events).await;
    assert!(
        timeout(Duration::from_millis(50), peer.next())
            .await
            .is_err(),
        "incompatible offline replay reached the wire"
    );
    drop(peer);
    let mut peer = accept(&listener, Properties::new()).await;
    connected(&mut events).await;
    for expected in ["first", "second"] {
        assert!(
            matches!(peer::next(&mut peer).await, Packet::Publish(packet) if packet.topic.as_str() == expected)
        );
    }
    client.disconnect().await;
}

#[tokio::test]
async fn restore_skips_subscriptions_unsupported_by_current_capabilities() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "restore-capabilities",
    )
    .protocol_version(ProtocolVersion::V5)
    .clean_start(false)
    .session_expiry_interval(Some(600))
    .keep_alive(0)
    .persistence_path(dir.path().join("client.dat"));
    config.reconnect_initial = Duration::from_millis(10);
    config.reconnect_max = Duration::from_millis(10);

    let (client, mut events) = Client::connect(config.clone()).await.unwrap();
    let mut peer = accept(&listener, Properties::new()).await;
    connected(&mut events).await;
    let filter = "$share/g/a/+";
    let options = SubscribeOptions::new(QoS::AtLeastOnce).subscription_id(7);
    peer::subscribe(&client, &mut peer, filter, options).await;
    client.disconnect().await;
    drop(peer);

    let limited = [
        Property::WildcardSubscriptionAvailable(false),
        Property::SubscriptionIdentifierAvailable(false),
        Property::SharedSubscriptionAvailable(false),
    ]
    .into_iter()
    .collect();
    let (client, mut events) = Client::connect(config.clone()).await.unwrap();
    let mut peer = accept(&listener, limited).await;
    connected(&mut events).await;
    assert!(
        timeout(Duration::from_millis(80), peer.next())
            .await
            .is_err(),
        "unsupported saved subscription reached the wire"
    );
    drop(peer);

    let mut peer = accept(&listener, Properties::new()).await;
    connected(&mut events).await;
    let Packet::Subscribe(sub) = peer::next(&mut peer).await else {
        panic!("expected restored SUBSCRIBE");
    };
    assert_eq!(sub.requests[0].filter.as_str(), filter);
    assert_eq!(
        sub.props
            .get(mqtt_proto::PropertyId::SubscriptionIdentifier),
        Some(&Property::SubscriptionIdentifier(7))
    );
    peer.send(Packet::Suback(mqtt_proto::packet::Suback {
        packet_id: sub.packet_id,
        entries: vec![mqtt_proto::packet::SubackEntry {
            reason: ReasonCode::GrantedQoS1,
        }],
        props: Properties::new(),
    }))
    .await
    .unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn capabilities_omitted_on_reconnect_restore_defaults() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "capabilities-refresh",
    )
    .protocol_version(ProtocolVersion::V5)
    .keep_alive(0);
    config.reconnect_initial = Duration::from_millis(10);
    let (client, mut events) = Client::connect(config).await.unwrap();
    let props = [
        Property::MaximumQoS(0),
        Property::RetainAvailable(false),
        Property::WildcardSubscriptionAvailable(false),
    ]
    .into_iter()
    .collect();
    let mut peer = accept(&listener, props).await;
    connected(&mut events).await;
    peer::rejected(
        client.publish("limited", b"data", QoS::AtLeastOnce, false),
        &mut peer,
        ReasonCode::QoSNotSupported,
    )
    .await;
    peer::rejected(
        client.subscribe("limited/+", QoS::AtLeastOnce),
        &mut peer,
        ReasonCode::WildcardSubscriptionsNotSupported,
    )
    .await;
    drop(peer);
    let mut peer = accept(&listener, Properties::new()).await;
    connected(&mut events).await;
    peer::publish(&client, &mut peer, QoS::ExactlyOnce, true).await;
    peer::subscribe(
        &client,
        &mut peer,
        "$share/group/allowed/+",
        SubscribeOptions::new(QoS::ExactlyOnce).subscription_id(7),
    )
    .await;
    client.disconnect().await;
}
