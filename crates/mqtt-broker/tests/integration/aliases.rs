use super::*;
use tokio::time::timeout;
use tokio_util::codec::Framed;

#[tokio::test]
async fn broker_outbound_aliases_follow_the_clients_advertised_limit() {
    for (server_limit, client_limit) in [(0, Some(2)), (4, None), (4, Some(1))] {
        let addr = spawn_broker_with_cfg(BrokerConfig {
            topic_alias_max: server_limit,
            ..BrokerConfig::default()
        })
        .await;
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut peer = Framed::new(stream, MqttCodec::with_default_limit(ProtocolVersion::V5));
        let props = client_limit
            .map(Property::TopicAliasMaximum)
            .into_iter()
            .collect();
        peer.send(Packet::Connect(
            Connect::new(ProtocolVersion::V5, "alias-negotiation").props(props),
        ))
        .await
        .unwrap();
        assert!(matches!(peer.next().await, Some(Ok(Packet::Connack(_)))));
        peer.send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("alias/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtMostOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert!(matches!(peer.next().await, Some(Ok(Packet::Suback(_)))));
        for (topic, slot) in [("alias/first", 1), ("alias/second", 2), ("alias/third", 3)] {
            peer.send(Packet::Publish(Publish::new(
                TopicName::new(topic).unwrap(),
                Bytes::from_static(b"data"),
                QoS::AtMostOnce,
            )))
            .await
            .unwrap();
            let packet = timeout(Duration::from_secs(2), peer.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Packet::Publish(publish) = packet else {
                panic!("expected delivery")
            };
            let expected = if slot <= client_limit.unwrap_or(0) {
                Some(Property::TopicAlias(slot))
            } else {
                None
            };
            assert_eq!(
                publish.props.get(PropertyId::TopicAlias),
                expected.as_ref(),
                "server={server_limit}, client={client_limit:?}, topic={topic}"
            );
        }
    }
}

#[tokio::test]
async fn inbound_alias_is_not_forwarded_or_retained_for_another_connection() {
    let addr = spawn_broker_with_cfg(BrokerConfig {
        topic_alias_max: 4,
        ..BrokerConfig::default()
    })
    .await;
    let stream = TcpStream::connect(&addr).await.unwrap();
    let mut publisher = Framed::new(stream, MqttCodec::with_default_limit(ProtocolVersion::V5));
    publisher
        .send(Packet::Connect(Connect::new(
            ProtocolVersion::V5,
            "aliased-publisher",
        )))
        .await
        .unwrap();
    assert!(matches!(
        publisher.next().await,
        Some(Ok(Packet::Connack(_)))
    ));
    publisher
        .send(Packet::Publish(
            Publish::new(
                TopicName::new("alias/retained").unwrap(),
                Bytes::from_static(b"data"),
                QoS::AtLeastOnce,
            )
            .packet_id(Some(PacketId(1)))
            .retain(true)
            .props([Property::TopicAlias(4)].into_iter().collect()),
        ))
        .await
        .unwrap();
    assert!(matches!(
        publisher.next().await,
        Some(Ok(Packet::Puback(_)))
    ));

    let stream = TcpStream::connect(addr).await.unwrap();
    let mut subscriber = Framed::new(stream, MqttCodec::with_default_limit(ProtocolVersion::V5));
    subscriber
        .send(Packet::Connect(Connect::new(
            ProtocolVersion::V5,
            "unaliased-subscriber",
        )))
        .await
        .unwrap();
    assert!(matches!(
        subscriber.next().await,
        Some(Ok(Packet::Connack(_)))
    ));
    subscriber
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("alias/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtMostOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    for live in [false, true] {
        if live {
            publisher
                .send(Packet::Publish(
                    Publish::new(
                        TopicName::from_utf8_unchecked(""),
                        Bytes::from_static(b"data"),
                        QoS::AtMostOnce,
                    )
                    .props([Property::TopicAlias(4)].into_iter().collect()),
                ))
                .await
                .unwrap();
        }
        let publish = loop {
            let packet = timeout(Duration::from_secs(2), subscriber.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            match packet {
                Packet::Publish(publish) => break publish,
                Packet::Suback(_) => continue,
                other => panic!("expected delivery, got {other:?}"),
            }
        };
        assert_eq!(publish.topic.as_str(), "alias/retained");
        assert_eq!(
            publish.props.get(PropertyId::TopicAlias),
            None,
            "live={live}"
        );
    }
}
