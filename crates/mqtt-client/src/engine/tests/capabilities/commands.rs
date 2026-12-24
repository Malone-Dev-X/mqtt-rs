use super::*;

#[tokio::test]
async fn capability_rejection_precedes_packet_size_and_preserves_identifiers() {
    let props = [
        Property::MaximumQoS(0),
        Property::RetainAvailable(false),
        Property::WildcardSubscriptionAvailable(false),
        Property::MaximumPacketSize(32),
    ]
    .into_iter()
    .collect();
    let (client, mut peer, _events) = peer::connect(ProtocolVersion::V5, props).await;
    peer::rejected(
        client.publish("a", &[0; 64], QoS::AtLeastOnce, true),
        &mut peer,
        ReasonCode::QoSNotSupported,
    )
    .await;
    peer::rejected(
        client.subscribe(
            "long/filter/that/exceeds/the/peer/limit/+",
            QoS::AtLeastOnce,
        ),
        &mut peer,
        ReasonCode::WildcardSubscriptionsNotSupported,
    )
    .await;
    assert!(matches!(
        client.publish("a", &[0; 64], QoS::AtMostOnce, false).await,
        Err(ClientError::PacketTooLarge { max: 32, .. })
    ));
    let id = peer::subscribe(
        &client,
        &mut peer,
        "a",
        SubscribeOptions::new(QoS::AtLeastOnce),
    )
    .await;
    assert_eq!(id.0, 1);
    client.disconnect().await;
}

#[tokio::test]
async fn capabilities_maximum_qos_rejects_publish_but_allows_higher_subscription_qos() {
    for maximum in [0, 1] {
        let props = [Property::MaximumQoS(maximum)].into_iter().collect();
        let (client, mut peer, _events) = peer::connect(ProtocolVersion::V5, props).await;
        let forbidden = if maximum == 0 {
            QoS::AtLeastOnce
        } else {
            QoS::ExactlyOnce
        };
        peer::rejected(
            client.publish("capability/forbidden", b"data", forbidden, false),
            &mut peer,
            ReasonCode::QoSNotSupported,
        )
        .await;
        peer::publish(&client, &mut peer, QoS::AtMostOnce, false).await;
        peer::subscribe(
            &client,
            &mut peer,
            "capability/exact",
            SubscribeOptions::new(QoS::ExactlyOnce),
        )
        .await;
        client.disconnect().await;
    }
}

#[tokio::test]
async fn capabilities_retain_unavailable_rejects_only_retained_publications() {
    let props = [Property::RetainAvailable(false)].into_iter().collect();
    let (client, mut peer, _events) = peer::connect(ProtocolVersion::V5, props).await;
    for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
        peer::rejected(
            client.publish("capability/forbidden", b"", qos, true),
            &mut peer,
            ReasonCode::RetainNotSupported,
        )
        .await;
    }
    peer::publish(&client, &mut peer, QoS::AtMostOnce, false).await;
    client.disconnect().await;
}

#[tokio::test]
async fn capabilities_wildcards_unavailable_rejects_both_kinds_and_shared_wildcards() {
    let props = [Property::WildcardSubscriptionAvailable(false)]
        .into_iter()
        .collect();
    let (client, mut peer, _events) = peer::connect(ProtocolVersion::V5, props).await;
    for filter in ["capability/+", "capability/#", "$share/group/capability/+"] {
        peer::rejected(
            client.subscribe(filter, QoS::AtLeastOnce),
            &mut peer,
            ReasonCode::WildcardSubscriptionsNotSupported,
        )
        .await;
    }
    let id = peer::subscribe(
        &client,
        &mut peer,
        "capability/exact",
        SubscribeOptions::new(QoS::ExactlyOnce),
    )
    .await;
    assert_eq!(id.0, 1, "rejected commands must not reserve identifiers");
    client.disconnect().await;
}

#[tokio::test]
async fn capabilities_shared_unavailable_does_not_reject_similar_literal_topics() {
    let props = [Property::SharedSubscriptionAvailable(false)]
        .into_iter()
        .collect();
    let (client, mut peer, _events) = peer::connect(ProtocolVersion::V5, props).await;
    peer::rejected(
        client.subscribe("$share/group/capability/exact", QoS::AtLeastOnce),
        &mut peer,
        ReasonCode::SharedSubscriptionsNotSupported,
    )
    .await;
    for filter in ["capability/+", "$share", "$shareholder/exact"] {
        peer::subscribe(
            &client,
            &mut peer,
            filter,
            SubscribeOptions::new(QoS::ExactlyOnce),
        )
        .await;
    }
    client.disconnect().await;
}

#[tokio::test]
async fn capabilities_identifiers_unavailable_rejects_only_subscriptions_with_identifiers() {
    let props = [Property::SubscriptionIdentifierAvailable(false)]
        .into_iter()
        .collect();
    let (client, mut peer, _events) = peer::connect(ProtocolVersion::V5, props).await;
    peer::rejected(
        client.subscribe_with_options(
            "capability/exact",
            SubscribeOptions::new(QoS::AtLeastOnce).subscription_id(7),
        ),
        &mut peer,
        ReasonCode::SubscriptionIdsNotSupported,
    )
    .await;
    peer::subscribe(
        &client,
        &mut peer,
        "capability/+",
        SubscribeOptions::new(QoS::ExactlyOnce),
    )
    .await;
    client.disconnect().await;
}
