use super::*;
use futures::{SinkExt as _, StreamExt as _};
use mqtt_proto::packet::{SubRequest, Subscribe};
use mqtt_proto::{PacketId, TopicFilter, TopicName};

#[tokio::test]
async fn refused_retained_qos_one_publish_keeps_old_value_and_has_no_success_ack()
-> Result<(), Box<dyn std::error::Error>> {
    for persistent in [false, true] {
        let shared = default_shared(BrokerConfig {
            retained_max_entries: 1,
            retained_max_bytes: 0,
            ..BrokerConfig::default()
        })?;
        let original = RetainedMessage::new(
            TopicName::new("test/quota/existing")?,
            Bytes::from_static(b"old"),
            1,
        );
        let original = original.properties(
            [Property::ContentType("application/json".into())]
                .into_iter()
                .collect(),
        );
        shared
            .retained
            .set(&original.topic, Some(original.clone()))?;
        let mut sub = Connect::new(ProtocolVersion::V5, "subscriber");
        if persistent {
            sub.props.insert(Property::SessionExpiryInterval(60))?;
        }
        let (mut sub, sub_task) = super::will_lifecycle::open(&shared, sub).await;
        sub.send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("test/quota/new")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await?;
        let sub_reply = sub.next().await.ok_or("subscriber disconnected")??;
        let Packet::Suback(_) = sub_reply else {
            return Err(format!("expected SUBACK, received {sub_reply:?}").into());
        };
        let (mut peer, peer_task) =
            super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher"))
                .await;
        let topic = TopicName::new("test/quota/new")?;
        peer.send(Packet::Publish(
            Publish::new(topic.clone(), Bytes::from_static(b"new"), QoS::AtLeastOnce)
                .packet_id(Some(PacketId(2)))
                .retain(true),
        ))
        .await?;
        let reply = tokio::time::timeout(Duration::from_secs(1), peer.next())
            .await?
            .ok_or("publisher disconnected before acknowledgement")??;
        let Packet::Puback(ack) = reply else {
            return Err(format!("expected ACK, received {reply:?}").into());
        };
        assert_eq!(ack.reason, ReasonCode::QuotaExceeded);
        assert_eq!(ack.packet_id, PacketId(2));
        let saved = shared
            .retained
            .get(&original.topic)?
            .ok_or("old retained value lost")?;
        assert_eq!(saved, original);
        assert!(shared.retained.get(&topic)?.is_none());
        sub.send(Packet::Pingreq).await?;
        assert!(matches!(
            sub.next().await.transpose()?,
            Some(Packet::Pingresp)
        ));
        drop(peer);
        peer_task.await?;
        drop(sub);
        sub_task.await?;
    }
    Ok(())
}

#[tokio::test]
async fn refused_retained_qos_two_publish_returns_pubrec_with_quota_exceeded()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        retained_max_entries: 1,
        retained_max_bytes: 0,
        ..BrokerConfig::default()
    })?;
    let original = RetainedMessage::new(
        TopicName::new("test/quota/existing")?,
        Bytes::from_static(b"old"),
        2,
    );
    shared
        .retained
        .set(&original.topic, Some(original.clone()))?;
    let (mut sub, sub_task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "subscriber")).await;
    sub.send(Packet::Subscribe(Subscribe {
        packet_id: PacketId(1),
        requests: vec![SubRequest {
            filter: TopicFilter::new("test/quota/new")?,
            options: SubscribeOptions::new(QoS::ExactlyOnce),
        }],
        props: Properties::new(),
    }))
    .await?;
    let sub_reply = sub.next().await.ok_or("subscriber disconnected")??;
    let Packet::Suback(_) = sub_reply else {
        return Err(format!("expected SUBACK, received {sub_reply:?}").into());
    };
    let (mut peer, peer_task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let topic = TopicName::new("test/quota/new")?;
    peer.send(Packet::Publish(
        Publish::new(topic.clone(), Bytes::from_static(b"new"), QoS::ExactlyOnce)
            .packet_id(Some(PacketId(3)))
            .retain(true),
    ))
    .await?;
    let reply = tokio::time::timeout(Duration::from_secs(1), peer.next())
        .await?
        .ok_or("publisher disconnected before PUBREC")??;
    let Packet::Pubrec(rec) = reply else {
        return Err(format!("expected PUBREC, received {reply:?}").into());
    };
    assert_eq!(
        rec.reason,
        ReasonCode::QuotaExceeded,
        "PUBREC must have QuotaExceeded reason"
    );
    assert_eq!(rec.packet_id, PacketId(3));
    // Old retained value must be intact.
    let saved = shared
        .retained
        .get(&original.topic)?
        .ok_or("old retained value lost")?;
    assert_eq!(saved, original);
    // New topic must not have a retained value.
    assert!(shared.retained.get(&topic)?.is_none());
    drop(peer);
    peer_task.await?;
    drop(sub);
    sub_task.await?;
    Ok(())
}

#[tokio::test]
async fn qos_two_pubrel_rejection_keeps_exchange_pending_without_success_pubcomp()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        retained_max_entries: 2,
        retained_max_bytes: 0,
        ..BrokerConfig::default()
    })?;
    let base = TopicName::new("test/quota/base")?;
    shared.retained.set(
        &base,
        Some(RetainedMessage::new(
            base.clone(),
            Bytes::from_static(b"base"),
            1,
        )),
    )?;
    let (mut sub, sub_task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "subscriber")).await;
    sub.send(Packet::Subscribe(Subscribe {
        packet_id: PacketId(1),
        requests: vec![SubRequest {
            filter: TopicFilter::new("test/quota/new")?,
            options: SubscribeOptions::new(QoS::ExactlyOnce),
        }],
        props: Properties::new(),
    }))
    .await?;
    let sub_reply = sub.next().await.ok_or("subscriber disconnected")??;
    let Packet::Suback(_) = sub_reply else {
        return Err(format!("expected SUBACK, received {sub_reply:?}").into());
    };
    let (mut peer, peer_task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let topic = TopicName::new("test/quota/new")?;
    // Fits at PUBLISH time: one entry plus this new topic within the two-entry budget.
    peer.send(Packet::Publish(
        Publish::new(topic.clone(), Bytes::from_static(b"new"), QoS::ExactlyOnce)
            .packet_id(Some(PacketId(5)))
            .retain(true),
    ))
    .await?;
    let reply = tokio::time::timeout(Duration::from_secs(1), peer.next())
        .await?
        .ok_or("publisher disconnected before PUBREC")??;
    let Packet::Pubrec(rec) = reply else {
        return Err(format!("expected PUBREC, received {reply:?}").into());
    };
    assert_eq!(rec.reason, ReasonCode::Success);
    // Fill the budget so the PUBREL delivery no longer fits.
    let fill = TopicName::new("test/quota/fill")?;
    shared.retained.set(
        &fill,
        Some(RetainedMessage::new(
            fill.clone(),
            Bytes::from_static(b"fill"),
            1,
        )),
    )?;
    peer.send(Packet::Pubrel(mqtt_proto::packet::Pubrel {
        packet_id: PacketId(5),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await?;
    // No PUBCOMP success for a refused retained write: the exchange stays pending.
    match tokio::time::timeout(Duration::from_millis(500), peer.next()).await {
        Err(_) => {}
        Ok(Some(Ok(packet))) => {
            return Err(format!("unexpected publisher packet after PUBREL: {packet:?}").into());
        }
        Ok(_) => {}
    }
    // Free the budget and retransmit: the pending exchange re-admits and completes.
    shared.retained.set(&fill, None)?;
    peer.send(Packet::Pubrel(mqtt_proto::packet::Pubrel {
        packet_id: PacketId(5),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await?;
    let reply = tokio::time::timeout(Duration::from_secs(1), peer.next())
        .await?
        .ok_or("publisher disconnected before PUBCOMP")??;
    let Packet::Pubcomp(comp) = reply else {
        return Err(format!("expected PUBCOMP, received {reply:?}").into());
    };
    assert_eq!(comp.reason, ReasonCode::Success);
    assert_eq!(
        shared
            .retained
            .get(&topic)?
            .ok_or("retained write lost after retransmit")?
            .payload,
        Bytes::from_static(b"new")
    );
    drop(peer);
    peer_task.await?;
    drop(sub);
    sub_task.await?;
    Ok(())
}

#[tokio::test]
async fn qos_two_packet_id_reuse_after_quota_rejection_admits_fresh()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        retained_max_entries: 1,
        retained_max_bytes: 0,
        ..BrokerConfig::default()
    })?;
    let original = RetainedMessage::new(
        TopicName::new("test/quota/existing")?,
        Bytes::from_static(b"old"),
        2,
    );
    shared
        .retained
        .set(&original.topic, Some(original.clone()))?;
    let (mut peer, peer_task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let topic = TopicName::new("test/quota/new")?;
    peer.send(Packet::Publish(
        Publish::new(
            topic.clone(),
            Bytes::from_static(b"first"),
            QoS::ExactlyOnce,
        )
        .packet_id(Some(PacketId(7)))
        .retain(true),
    ))
    .await?;
    let reply = tokio::time::timeout(Duration::from_secs(1), peer.next())
        .await?
        .ok_or("publisher disconnected before PUBREC")??;
    let Packet::Pubrec(rec) = reply else {
        return Err(format!("expected PUBREC, received {reply:?}").into());
    };
    assert_eq!(rec.reason, ReasonCode::QuotaExceeded);
    // Free the budget, then reuse the packet ID with a new message.
    shared.retained.set(&original.topic, None)?;
    peer.send(Packet::Publish(
        Publish::new(
            topic.clone(),
            Bytes::from_static(b"second"),
            QoS::ExactlyOnce,
        )
        .packet_id(Some(PacketId(7)))
        .retain(true),
    ))
    .await?;
    let reply = tokio::time::timeout(Duration::from_secs(1), peer.next())
        .await?
        .ok_or("publisher disconnected before PUBREC")??;
    let Packet::Pubrec(rec) = reply else {
        return Err(format!("expected PUBREC, received {reply:?}").into());
    };
    assert_eq!(
        rec.reason,
        ReasonCode::Success,
        "a reused packet ID must be admitted as a fresh exchange, not the rejected one"
    );
    peer.send(Packet::Pubrel(mqtt_proto::packet::Pubrel {
        packet_id: PacketId(7),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await?;
    let reply = tokio::time::timeout(Duration::from_secs(1), peer.next())
        .await?
        .ok_or("publisher disconnected before PUBCOMP")??;
    let Packet::Pubcomp(comp) = reply else {
        return Err(format!("expected PUBCOMP, received {reply:?}").into());
    };
    assert_eq!(comp.reason, ReasonCode::Success);
    // The retained write belongs to the reused message, not the rejected one.
    let stored = shared
        .retained
        .get(&topic)?
        .ok_or("retained write missing after packet ID reuse")?;
    assert_eq!(stored.payload, Bytes::from_static(b"second"));
    // The freed budget entry is the reused message's, not the rejected one's.
    assert!(shared.retained.get(&original.topic)?.is_none());
    drop(peer);
    peer_task.await?;
    Ok(())
}

#[tokio::test]
async fn will_retained_quota_refusal_routes_without_retention()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        retained_max_entries: 1,
        retained_max_bytes: 0,
        ..BrokerConfig::default()
    })?;
    let base = TopicName::new("test/quota/base")?;
    let base_message = RetainedMessage::new(base.clone(), Bytes::from_static(b"base"), 1);
    shared.retained.set(&base, Some(base_message.clone()))?;
    let (mut sub, sub_task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "subscriber")).await;
    let will_topic = TopicName::new("test/will/topic")?;
    sub.send(Packet::Subscribe(Subscribe {
        packet_id: PacketId(1),
        requests: vec![SubRequest {
            filter: TopicFilter::new("test/will/topic")?,
            options: SubscribeOptions::new(QoS::AtLeastOnce),
        }],
        props: Properties::new(),
    }))
    .await?;
    let sub_reply = sub.next().await.ok_or("subscriber disconnected")??;
    let Packet::Suback(_) = sub_reply else {
        return Err(format!("expected SUBACK, received {sub_reply:?}").into());
    };
    let identity = crate::auth::Identity {
        principal: "willer".into(),
        client_id: "willer".into(),
        groups: Vec::new(),
    };
    let will = Some(
        mqtt_proto::packet::LastWill::new(
            will_topic.clone(),
            Bytes::from_static(b"gone"),
            QoS::AtLeastOnce,
        )
        .retain(true),
    );
    // A quota refusal must not fail the Will path: it routes without retention.
    let acl = shared.current_acl();
    super::super::will::publish_will(&shared, &identity, &acl, &will, 0).await?;
    let delivery = tokio::time::timeout(Duration::from_secs(1), sub.next())
        .await?
        .ok_or("subscriber disconnected before the Will")??;
    let Packet::Publish(publish) = delivery else {
        return Err(format!("expected the Will PUBLISH, received {delivery:?}").into());
    };
    assert_eq!(publish.topic, will_topic);
    // Refused retention: no new retained value, the old one intact.
    assert!(shared.retained.get(&will_topic)?.is_none());
    assert_eq!(shared.retained.get(&base)?, Some(base_message));
    drop(sub);
    sub_task.await?;
    Ok(())
}

#[tokio::test]
async fn recovered_will_quota_refusal_keeps_routing_without_retention()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        retained_max_entries: 1,
        retained_max_bytes: 0,
        ..BrokerConfig::default()
    })?;
    let base = TopicName::new("test/quota/base")?;
    let base_message = RetainedMessage::new(base.clone(), Bytes::from_static(b"base"), 1);
    shared.retained.set(&base, Some(base_message.clone()))?;
    let record = crate::store::StoredWill {
        id: 1,
        identity: crate::auth::Identity {
            principal: "willer".into(),
            client_id: "willer".into(),
            groups: Vec::new(),
        },
        message: mqtt_proto::Message::new(
            TopicName::new("test/will/recovered")?,
            Bytes::from_static(b"gone"),
            QoS::AtLeastOnce,
        )
        .retain(true),
        deadline: Instant::now(),
    };
    // One quota-refused record must not abort the recovery of its siblings.
    let publish = mqtt_proto::packet::Publish::new(
        TopicName::new("test/will/recovered")?,
        Bytes::from_static(b"gone"),
        QoS::AtLeastOnce,
    );
    let delivery = crate::deliver::RoutedPublish::from_publish(
        &publish,
        "receiver",
        SubscribeOptions::new(QoS::AtLeastOnce),
        Vec::new(),
    );
    super::super::offline::enqueue_recovered(&shared, &record, std::slice::from_ref(&delivery))
        .await?;
    // The refused retention did not stop the sibling offline enqueue.
    let enqueued = shared
        .messages
        .next_offline("receiver")?
        .ok_or("sibling offline delivery lost after a quota refusal")?;
    assert_eq!(enqueued.message.payload, Bytes::from_static(b"gone"));
    assert!(
        shared
            .retained
            .get(&TopicName::new("test/will/recovered")?)?
            .is_none()
    );
    assert!(shared.retained.get(&base)?.is_some());
    Ok(())
}
