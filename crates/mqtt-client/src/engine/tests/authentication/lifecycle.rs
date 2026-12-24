use super::*;

#[tokio::test]
async fn deadline_covers_all_authentication_rounds() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let cfg = configured(&listener, &trace);
    let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
    let (mut peer, _) = accept(&listener).await;
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_secs(3)).await;
        peer.send(challenge(
            ReasonCode::ContinueAuthentication,
            Some(METHOD),
            b"repeat",
        ))
        .await
        .unwrap();
        assert!(matches!(packet(&mut peer).await, Packet::Auth(_)));
    }
    assert!(
        timeout(Duration::from_secs(2), connecting)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(trace.dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn disconnect_interrupts_handshake_and_drops_algorithm() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let (client, mut events) = Client::connect(configured(&listener, &trace))
        .await
        .unwrap();
    let (mut peer, _) = accept(&listener).await;
    peer.send(challenge(
        ReasonCode::ContinueAuthentication,
        Some(METHOD),
        b"repeat",
    ))
    .await
    .unwrap();
    assert!(matches!(packet(&mut peer).await, Packet::Auth(_)));
    timeout(Duration::from_secs(1), client.disconnect())
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_secs(1), peer.next())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(trace.dropped.load(Ordering::SeqCst), 1);
    while let Some(event) = events.recv().await {
        assert!(!matches!(event, ClientEvent::Connected));
    }
}

#[tokio::test]
async fn connected_and_queued_publication_wait_for_final_validation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let cfg = configured(&listener, &trace);
    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let (mut peer, _) = accept(&listener).await;
    let sender = client.clone();
    let publication = tokio::spawn(async move {
        sender
            .publish("after-auth", b"held", QoS::AtLeastOnce, false)
            .await
    });
    peer.send(challenge(
        ReasonCode::ContinueAuthentication,
        Some(METHOD),
        b"challenge-1",
    ))
    .await
    .unwrap();
    assert!(matches!(packet(&mut peer).await, Packet::Auth(_)));
    assert!(
        timeout(Duration::from_millis(30), events.recv())
            .await
            .is_err()
    );
    assert!(!publication.is_finished());
    peer.send(connack(Some(METHOD), Some(b"private-invalid-proof")))
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_secs(1), peer.next())
            .await
            .unwrap()
            .is_none()
    );
    let (mut peer, _) = accept(&listener).await;
    peer.send(connack(Some(METHOD), Some(b"server-proof")))
        .await
        .unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap(),
        Some(ClientEvent::Connected)
    ));
    assert!(matches!(packet(&mut peer).await, Packet::Publish(p) if p.payload.as_ref() == b"held"));
    assert!(publication.await.unwrap().is_ok());
    assert_eq!(trace.created.load(Ordering::SeqCst), 2);
    client.disconnect().await;
}

#[tokio::test]
async fn challenge_callback_errors_are_redacted() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let cfg = configured(&listener, &trace);
    let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
    let (mut peer, _) = accept(&listener).await;
    peer.send(challenge(
        ReasonCode::ContinueAuthentication,
        Some(METHOD),
        b"private-callback-error",
    ))
    .await
    .unwrap();
    let error = connecting.await.unwrap().err().unwrap().to_string();
    assert!(!error.contains("private"));
    assert_eq!(trace.challenges.lock().unwrap().len(), 1);
    assert_eq!(trace.dropped.load(Ordering::SeqCst), 1);
}
