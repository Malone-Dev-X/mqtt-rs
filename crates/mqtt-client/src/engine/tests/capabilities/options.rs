use super::*;

#[tokio::test]
async fn capabilities_defaults_allow_all_features_for_every_protocol_version() {
    for version in [
        ProtocolVersion::V31,
        ProtocolVersion::V311,
        ProtocolVersion::V5,
    ] {
        let (client, mut peer, _events) = peer::connect(version, Properties::new()).await;
        for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
            peer::publish(&client, &mut peer, qos, true).await;
        }
        peer::subscribe(
            &client,
            &mut peer,
            "capability/+",
            SubscribeOptions::new(QoS::ExactlyOnce),
        )
        .await;
        if version == ProtocolVersion::V5 {
            peer::subscribe(
                &client,
                &mut peer,
                "$share/group/capability/#",
                SubscribeOptions::new(QoS::ExactlyOnce).subscription_id(7),
            )
            .await;
        }
        client.disconnect().await;
    }
}

#[tokio::test]
async fn capabilities_explicit_availability_flags_allow_supported_commands() {
    let props = [
        Property::MaximumQoS(1),
        Property::RetainAvailable(true),
        Property::WildcardSubscriptionAvailable(true),
        Property::SharedSubscriptionAvailable(true),
        Property::SubscriptionIdentifierAvailable(true),
    ]
    .into_iter()
    .collect();
    let (client, mut peer, _events) = peer::connect(ProtocolVersion::V5, props).await;
    peer::publish(&client, &mut peer, QoS::AtLeastOnce, true).await;
    peer::subscribe(
        &client,
        &mut peer,
        "$share/group/capability/+",
        SubscribeOptions::new(QoS::ExactlyOnce).subscription_id(268_435_455),
    )
    .await;
    client.disconnect().await;
}

#[tokio::test]
async fn capabilities_unsubscribe_remains_available_when_subscription_features_are_disabled() {
    let props = [
        Property::WildcardSubscriptionAvailable(false),
        Property::SharedSubscriptionAvailable(false),
    ]
    .into_iter()
    .collect();
    let (client, mut peer, _events) = peer::connect(ProtocolVersion::V5, props).await;
    let server = async {
        let Packet::Unsubscribe(packet) = peer::next(&mut peer).await else {
            panic!("expected UNSUBSCRIBE");
        };
        peer.send(Packet::Unsuback(mqtt_proto::Unsuback {
            packet_id: packet.packet_id,
            entries: vec![mqtt_proto::UnsubackReason {
                reason: ReasonCode::NoSubscriptionExisted,
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    };
    let (result, ()) = tokio::join!(client.unsubscribe("$share/group/capability/+"), server);
    result.unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn capabilities_invalid_subscription_identifiers_fail_before_writing() {
    let (client, mut peer, _events) = peer::connect(ProtocolVersion::V5, Properties::new()).await;
    for id in [0, 268_435_456, u32::MAX] {
        tokio::select! {
            biased;
            result = timeout(Duration::from_secs(2), client.subscribe_with_options("invalid", SubscribeOptions::new(QoS::AtLeastOnce).subscription_id(id))) => {
                assert!(matches!(result.unwrap(), Err(ClientError::Proto(mqtt_proto::ProtoError::MalformedProperty(mqtt_proto::PropertyId::SubscriptionIdentifier)))));
            }
            packet = peer.next() => panic!("invalid identifier reached the wire: {packet:?}"),
        }
    }
    peer::subscribe(
        &client,
        &mut peer,
        "valid",
        SubscribeOptions::new(QoS::AtLeastOnce).subscription_id(1),
    )
    .await;
    client.disconnect().await;
}
