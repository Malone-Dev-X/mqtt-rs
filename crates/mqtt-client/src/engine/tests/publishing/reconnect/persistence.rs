use super::*;
use std::fs;

async fn fixture() -> (tempfile::TempDir, TcpListener, ClientConfig) {
    let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "durable",
    )
    .protocol_version(ProtocolVersion::V5)
    .clean_start(false)
    .session_expiry_interval(Some(600))
    .reconnect_initial(Duration::from_secs(30))
    .persistence_path(dir.path().join("client.dat"));
    (dir, listener, cfg)
}

async fn start(
    listener: &TcpListener,
    cfg: &ClientConfig,
    present: bool,
) -> (Client, Peer, Events) {
    let (client, mut events) = Client::connect(cfg.clone()).await.unwrap();
    let peer = accept(listener, present, 1).await;
    next_connected(&mut events).await;
    (client, peer, events)
}

#[tokio::test]
async fn restart_drains_inflight_then_credit_blocked_then_offline_and_clears_acks() {
    let (_dir, listener, cfg) = fixture().await;
    let (client, mut peer, mut events) = start(&listener, &cfg, false).await;
    let first = publish(&client, &mut peer, QoS::AtLeastOnce).await;
    client
        .publish("t", b"blocked", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    drop(peer);
    assert!(matches!(
        timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap(),
        Some(ClientEvent::Disconnected { .. })
    ));
    assert_eq!(
        client
            .publish("t", b"offline", QoS::AtLeastOnce, true)
            .await
            .unwrap(),
        PublishResult::QueuedOffline
    );
    client.disconnect().await;
    let (client, mut peer, mut events) = start(&listener, &cfg, true).await;
    for payload in [b"payload".as_slice(), b"blocked", b"offline"] {
        let Packet::Publish(p) = next_packet(&mut peer).await else {
            panic!("missing replay")
        };
        assert_eq!(p.payload.as_ref(), payload);
        assert_eq!(p.dup, payload == b"payload");
        assert_eq!(p.retain, payload == b"offline");
        let packet_id = p.packet_id.unwrap();
        if p.dup {
            assert_eq!(packet_id, first);
        }
        peer.send(Packet::Puback(Puback {
            packet_id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert_published(&mut events, packet_id).await;
    }
    client.disconnect().await;
    let (client, mut peer, _events) = start(&listener, &cfg, true).await;
    client
        .publish("marker", b"", QoS::AtMostOnce, false)
        .await
        .unwrap();
    assert!(
        matches!(next_packet(&mut peer).await, Packet::Publish(p) if p.topic.as_str() == "marker")
    );
    client.disconnect().await;
}

#[tokio::test]
async fn restart_resumes_both_qos2_directions_only_if_session_present() {
    for present in [true, false] {
        let (_dir, listener, cfg) = fixture().await;
        let (client, mut peer, _events) = start(&listener, &cfg, false).await;
        let id = publish(&client, &mut peer, QoS::ExactlyOnce).await;
        peer.send(Packet::Pubrec(Pubrec {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert!(matches!(next_packet(&mut peer).await, Packet::Pubrel(_)));
        peer.send(Packet::Publish(
            Publish::new(
                TopicName::new("incoming").unwrap(),
                bytes::Bytes::from_static(b"in"),
                QoS::ExactlyOnce,
            )
            .packet_id(Some(id)),
        ))
        .await
        .unwrap();
        assert!(matches!(next_packet(&mut peer).await, Packet::Pubrec(_)));
        client.disconnect().await;
        let (client, mut peer, mut events) = start(&listener, &cfg, present).await;
        if present {
            assert!(matches!(next_packet(&mut peer).await, Packet::Pubrel(p) if p.packet_id == id));
        } else {
            assert!(
                matches!(next_packet(&mut peer).await, Packet::Publish(p) if !p.dup && p.payload.as_ref() == b"payload")
            );
        }
        peer.send(Packet::Pubrel(Pubrel {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
        let expected = if present {
            ReasonCode::Success
        } else {
            ReasonCode::PacketIdNotFound
        };
        assert!(matches!(next_packet(&mut peer).await, Packet::Pubcomp(p) if p.reason == expected));
        if present {
            assert!(
                matches!(events.recv().await, Some(ClientEvent::Message(m)) if m.payload.as_ref() == b"in")
            );
        }
        assert_no_event(&mut events).await;
        client.disconnect().await;
    }
}

#[tokio::test]
async fn missing_session_requeues_outbound_beyond_the_new_send_window() {
    let (_dir, listener, cfg) = fixture().await;
    let (client, mut events) = Client::connect(cfg.clone()).await.unwrap();
    let mut peer = accept(&listener, false, 2).await;
    next_connected(&mut events).await;
    for payload in [b"first".as_slice(), b"second"] {
        assert_eq!(
            client
                .publish("t", payload.to_vec(), QoS::AtLeastOnce, false)
                .await
                .unwrap(),
            PublishResult::Sent
        );
        let Packet::Publish(publish) = next_packet(&mut peer).await else {
            panic!("missing initial PUBLISH");
        };
        assert_eq!(publish.payload.as_ref(), payload);
    }
    client.disconnect().await;

    // Broker forgot the session and advertises a smaller send window: only the
    // first publication fits in the new outbound exchange set.
    let (client, mut events) = Client::connect(cfg.clone()).await.unwrap();
    let mut peer = accept(&listener, false, 1).await;
    next_connected(&mut events).await;
    let Packet::Publish(first) = next_packet(&mut peer).await else {
        panic!("missing first replayed PUBLISH");
    };
    assert_eq!(first.payload.as_ref(), b"first");
    assert!(
        timeout(Duration::from_millis(40), peer.next())
            .await
            .is_err()
    );
    client.disconnect().await;

    // Restart again: the queued second publication must still be durable.
    let (client, mut peer, mut events) = start(&listener, &cfg, true).await;
    let Packet::Publish(first) = next_packet(&mut peer).await else {
        panic!("missing resumed PUBLISH");
    };
    assert_eq!(first.payload.as_ref(), b"first");
    assert!(first.dup);
    let first_id = first.packet_id.unwrap();
    peer.send(Packet::Puback(Puback {
        packet_id: first_id,
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert_published(&mut events, first_id).await;
    let Packet::Publish(second) = next_packet(&mut peer).await else {
        panic!("missing queued second PUBLISH");
    };
    assert_eq!(second.payload.as_ref(), b"second");
    client.disconnect().await;
}

#[tokio::test]
async fn reject_busy_foreign_or_corrupt_store_before_network() {
    let (_dir, _listener, cfg) = fixture().await;
    let cfg = cfg.credentials("alice", "private-password");
    let (client, _events) = Client::connect(cfg.clone()).await.unwrap();
    assert!(matches!(
        Client::connect(cfg.clone()).await,
        Err(ClientError::Io(_))
    ));
    client.disconnect().await;
    let path = cfg.persistence_path.as_ref().unwrap();
    let bytes = fs::read(path).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("private-password"));
    for alien in [
        ClientConfig {
            client_id: "other".into(),
            ..cfg.clone()
        },
        ClientConfig {
            uri: "mqtt://localhost:1234".into(),
            ..cfg.clone()
        },
        cfg.clone().username("bob"),
        cfg.clone().protocol_version(ProtocolVersion::V311),
    ] {
        assert!(matches!(
            Client::connect(alien).await,
            Err(ClientError::Io(_))
        ));
        assert_eq!(fs::read(path).unwrap(), bytes);
    }
    fs::write(path, b"broken").unwrap();
    assert!(matches!(
        Client::connect(cfg.clone()).await,
        Err(ClientError::Io(_))
    ));
    assert_eq!(fs::read(path).unwrap(), b"broken");
}

#[tokio::test]
async fn failed_checkpoint_never_claims_acceptance_or_sends_publish() {
    let (_dir, listener, cfg) = fixture().await;
    let (client, mut peer, mut events) = start(&listener, &cfg, false).await;
    let path = cfg.persistence_path.unwrap();
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(matches!(
        client
            .publish("t", b"payload", QoS::AtLeastOnce, false)
            .await,
        Err(ClientError::Io(_))
    ));
    assert!(matches!(
        events.recv().await,
        Some(ClientEvent::Disconnected { .. })
    ));
    assert!(peer.next().await.is_none());
}

mod subscriptions;
