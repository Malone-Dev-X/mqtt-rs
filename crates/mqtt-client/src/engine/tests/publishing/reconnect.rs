use super::*;

mod offline;
mod persistence;

async fn accept(listener: &TcpListener, present: bool, window: u16) -> Peer {
    let (stream, _) = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    assert!(matches!(next_packet(&mut peer).await, Packet::Connect(c) if !c.clean_start));
    let mut props = Properties::new();
    props.insert(Property::ReceiveMaximum(window)).unwrap();
    peer.send(Packet::Connack(Connack {
        session_present: present,
        reason: ReasonCode::Success,
        props,
    }))
    .await
    .unwrap();
    peer
}

async fn setup() -> (TcpListener, Client, Peer, Events) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "reconnect",
    )
    .protocol_version(ProtocolVersion::V5)
    .clean_start(false)
    .session_expiry_interval(Some(3600))
    .reconnect_initial(Duration::from_millis(10))
    .reconnect_max(Duration::from_millis(10));
    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let peer = accept(&listener, false, 1).await;
    next_connected(&mut events).await;
    (listener, client, peer, events)
}

async fn next_connected(events: &mut Events) {
    loop {
        if matches!(
            timeout(Duration::from_secs(2), events.recv())
                .await
                .unwrap(),
            Some(ClientEvent::Connected)
        ) {
            break;
        }
    }
}

#[tokio::test]
async fn reconnect_resumes_qos1_id_then_drains_queued_message() {
    let (listener, client, mut peer, mut events) = setup().await;
    let id = publish(&client, &mut peer, QoS::AtLeastOnce).await;
    client
        .publish("events/queued", b"second", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(40), peer.next())
            .await
            .is_err(),
        "peer Receive Maximum must constrain sends"
    );
    drop(peer);
    let mut peer = accept(&listener, true, 1).await;
    next_connected(&mut events).await;
    assert!(
        matches!(next_packet(&mut peer).await, Packet::Publish(p) if p.packet_id == Some(id) && p.dup)
    );
    peer.send(Packet::Puback(Puback {
        packet_id: id,
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert_published(&mut events, id).await;
    let Packet::Publish(queued) = next_packet(&mut peer).await else {
        panic!("queued PUBLISH missing");
    };
    assert_eq!(queued.payload.as_ref(), b"second");
    let id = queued.packet_id.unwrap();
    peer.send(Packet::Puback(Puback {
        packet_id: id,
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert_published(&mut events, id).await;
    assert_no_event(&mut events).await;
    client.disconnect().await;
}

#[tokio::test]
async fn reconnect_qos2_uses_pubrel_only_when_peer_session_present() {
    for present in [true, false] {
        let (listener, client, mut peer, mut events) = setup().await;
        let id = publish(&client, &mut peer, QoS::ExactlyOnce).await;
        peer.send(Packet::Pubrec(Pubrec {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert!(matches!(next_packet(&mut peer).await, Packet::Pubrel(_)));
        drop(peer);
        let mut peer = accept(&listener, present, 1).await;
        next_connected(&mut events).await;
        let replay = next_packet(&mut peer).await;
        let replay_id = if present {
            let Packet::Pubrel(rel) = replay else {
                panic!("expected resumed PUBREL, got {replay:?}");
            };
            assert_eq!(rel.packet_id, id);
            id
        } else {
            let Packet::Publish(p) = replay else {
                panic!("expected new PUBLISH, got {replay:?}");
            };
            assert!(!p.dup);
            assert_eq!(p.payload.as_ref(), b"payload");
            let replay_id = p.packet_id.unwrap();
            peer.send(Packet::Pubrec(Pubrec {
                packet_id: replay_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await
            .unwrap();
            assert!(
                matches!(next_packet(&mut peer).await, Packet::Pubrel(p) if p.packet_id == replay_id)
            );
            replay_id
        };
        peer.send(Packet::Pubcomp(Pubcomp {
            packet_id: replay_id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert_published(&mut events, replay_id).await;
        assert_no_event(&mut events).await;
        client.disconnect().await;
    }
}
