use super::*;
use tokio::io::AsyncWriteExt;

async fn closed(peer: &mut Peer) {
    assert!(
        timeout(Duration::from_secs(2), peer.next())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn unavailable_does_not_write_or_disconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = configured(&listener, &Arc::new(Trace::default()));
    cfg.enhanced_auth = None;
    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let (mut peer, _) = accept(&listener).await;
    peer.send(connack(None, None)).await.unwrap();
    assert!(matches!(events.recv().await, Some(ClientEvent::Connected)));
    assert!(matches!(
        client.reauthenticate().await,
        Err(ClientError::ReauthenticationUnavailable)
    ));
    client
        .publish("ok", b"ok", QoS::AtMostOnce, false)
        .await
        .unwrap();
    assert!(matches!(packet(&mut peer).await, Packet::Publish(_)));
    client.disconnect().await;
}

#[tokio::test]
async fn invalid_packets_never_reach_callbacks() {
    for invalid in [
        Some(challenge(
            ReasonCode::Reauthenticate,
            Some(METHOD),
            b"repeat",
        )),
        Some(challenge(
            ReasonCode::ContinueAuthentication,
            Some("other"),
            b"repeat",
        )),
        Some(challenge(ReasonCode::ContinueAuthentication, None, b"")),
        Some(challenge(ReasonCode::Success, None, b"")),
        Some(challenge(
            ReasonCode::Success,
            Some("other"),
            b"server-proof",
        )),
        None,
    ] {
        let (client, _events, mut peer, trace) = online().await;
        let pending = start(&client, &mut peer).await;
        let malformed_wire = invalid.is_none();
        if let Some(packet) = invalid {
            peer.send(packet).await.unwrap();
        } else {
            peer.get_mut()
                .write_all(&[0xf0, 5, 0x18, 3, 0x16, 0, 1])
                .await
                .unwrap();
        }
        assert!(matches!(
            pending.await.unwrap(),
            Err(ClientError::ProtocolViolation)
        ));
        if malformed_wire {
            assert!(matches!(
                timeout(Duration::from_secs(2), peer.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
                Packet::Disconnect(disconnect) if disconnect.reason == ReasonCode::MalformedPacket
            ));
        }
        closed(&mut peer).await;
        assert!(trace.challenges.lock().unwrap().is_empty());
        assert_eq!(trace.final_data.lock().unwrap().len(), 1);
        client.disconnect().await;
    }
}

#[tokio::test]
async fn unsolicited_success_closes_connection() {
    let (client, _events, mut peer, trace) = online().await;
    success(&mut peer).await;
    closed(&mut peer).await;
    assert_eq!(trace.final_data.lock().unwrap().len(), 1);
    client.disconnect().await;
}

#[tokio::test]
async fn rejection_preserves_only_reason() {
    let (client, _events, mut peer, _) = online().await;
    let pending = start(&client, &mut peer).await;
    peer.send(Packet::Disconnect(mqtt_proto::Disconnect {
        reason: ReasonCode::NotAuthorized,
        props: [Property::ReasonString("private".into())]
            .into_iter()
            .collect(),
    }))
    .await
    .unwrap();
    let error = pending.await.unwrap().unwrap_err();
    assert!(matches!(
        error,
        ClientError::ReauthenticationRejected {
            reason: ReasonCode::NotAuthorized
        }
    ));
    assert!(!format!("{error} {error:?}").contains("private"));
    closed(&mut peer).await;
    client.disconnect().await;
}

#[tokio::test]
async fn challenge_and_finish_errors_are_redacted() {
    for reason in [ReasonCode::ContinueAuthentication, ReasonCode::Success] {
        let (client, _events, mut peer, _) = online().await;
        let pending = start(&client, &mut peer).await;
        peer.send(challenge(reason, Some(METHOD), b"private"))
            .await
            .unwrap();
        let err = pending.await.unwrap().unwrap_err();
        assert!(matches!(err, ClientError::ReauthenticationFailed));
        assert!(!format!("{err} {err:?}").contains("private"));
        closed(&mut peer).await;
        client.disconnect().await;
    }
}

#[tokio::test]
async fn one_ten_second_deadline_includes_all_rounds() {
    let (client, _events, mut peer, _) = online().await;
    let pending = start(&client, &mut peer).await;
    let began = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(4)).await;
    peer.send(challenge(
        ReasonCode::ContinueAuthentication,
        Some(METHOD),
        b"repeat",
    ))
    .await
    .unwrap();
    expect_auth(&mut peer, ReasonCode::ContinueAuthentication, b"response").await;
    assert!(matches!(
        timeout(Duration::from_secs(8), pending)
            .await
            .unwrap()
            .unwrap(),
        Err(ClientError::ReauthenticationTimeout)
    ));
    assert!(began.elapsed() >= Duration::from_millis(9800));
    closed(&mut peer).await;
    client.disconnect().await;
}
