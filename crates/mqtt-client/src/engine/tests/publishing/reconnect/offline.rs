use super::*;

#[tokio::test]
async fn initial_connection_keeps_commands_until_connack() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "initial",
    )
    .protocol_version(ProtocolVersion::V5)
    .clean_start(false);
    let (client, _events) = Client::connect(cfg).await.unwrap();
    let publisher = client.clone();
    let request = tokio::spawn(async move {
        publisher
            .publish("initial", b"message", QoS::AtMostOnce, false)
            .await
    });
    let mut peer = accept(&listener, false, 1).await;
    assert_eq!(request.await.unwrap().unwrap(), PublishResult::Sent);
    assert!(
        matches!(next_packet(&mut peer).await, Packet::Publish(p) if p.payload.as_ref() == b"message")
    );
    client.disconnect().await;
}

#[tokio::test]
async fn offline_replay_applies_generated_publish_actions() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = Arc::new(
        ClientConfig::new(
            format!("mqtt://{}", listener.local_addr().unwrap()),
            "offline",
        )
        .protocol_version(ProtocolVersion::V5)
        .clean_start(false),
    );
    let (event_tx, mut events) = crate::event_queue::channel();
    let (cmd_tx, cmd_rx) = mpsc::channel(32);
    let notify = Arc::new(Notify::new());
    let (shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
    let client = Client {
        auth: None,
        cmd_tx,
        command_bytes: Arc::new(tokio::sync::Semaphore::new(cfg.outbound_queue_max_bytes)),
        notify: notify.clone(),
        shutdown,
    };
    let task = tokio::spawn(run_driver(
        cfg,
        cmd_rx,
        event_tx,
        notify,
        shutdown_rx,
        tokio::sync::watch::channel(None).0,
    ));
    let (stream, _) = listener.accept().await.unwrap();
    drop(stream);
    let status = timeout(
        Duration::from_millis(100),
        client.publish("offline", b"queued", QoS::AtLeastOnce, false),
    )
    .await
    .expect("commands must be handled during reconnect backoff")
    .unwrap();
    assert_eq!(status, PublishResult::QueuedOffline);
    let mut peer = accept(&listener, false, 1).await;
    next_connected(&mut events).await;
    let Packet::Publish(message) = next_packet(&mut peer).await else {
        panic!("offline publication missing");
    };
    assert_eq!(message.topic.as_str(), "offline");
    assert_eq!(message.payload.as_ref(), b"queued");
    let packet_id = message.packet_id.unwrap();
    peer.send(Packet::Puback(Puback {
        packet_id,
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert_published(&mut events, packet_id).await;
    client.disconnect().await;
    timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn offline_replay_waits_for_capacity_without_losing_accepted_publications() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "bounded-replay",
    )
    .protocol_version(ProtocolVersion::V5)
    .clean_start(false);
    cfg.outbound_queue_max_entries = 1;
    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    drop(stream);
    for payload in [b"first", b"other", b"third"] {
        assert_eq!(
            client
                .publish("offline", payload.as_slice(), QoS::AtLeastOnce, false)
                .await
                .unwrap(),
            PublishResult::QueuedOffline
        );
    }
    let mut peer = accept(&listener, false, 1).await;
    next_connected(&mut events).await;
    for expected in [b"first", b"other", b"third"] {
        let Packet::Publish(publish) = next_packet(&mut peer).await else {
            panic!("accepted message lost");
        };
        assert_eq!(publish.payload.as_ref(), expected);
        peer.send(Packet::Puback(Puback {
            packet_id: publish.packet_id.unwrap(),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    }
    client.disconnect().await;
}
mod packet_size;
