use super::*;

#[tokio::test]
async fn multi_round_authentication_verifies_final_data() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let cfg = configured(&listener, &trace);
    let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
    let (mut peer, connect) = accept(&listener).await;
    assert_eq!(
        connect.props.get(PropertyId::AuthenticationMethod),
        Some(&Property::AuthenticationMethod(METHOD.into()))
    );
    assert!(
        matches!(connect.props.get(PropertyId::AuthenticationData), Some(Property::AuthenticationData(data)) if data.as_ref() == b"client-initial")
    );
    for (input, output) in [
        (b"challenge-1", b"response-1"),
        (b"challenge-2", b"response-2"),
    ] {
        peer.send(challenge(
            ReasonCode::ContinueAuthentication,
            Some(METHOD),
            input,
        ))
        .await
        .unwrap();
        let Packet::Auth(response) = packet(&mut peer).await else {
            panic!("expected response");
        };
        assert_eq!(response.reason, ReasonCode::ContinueAuthentication);
        assert_eq!(
            response.props.get(PropertyId::AuthenticationMethod),
            Some(&Property::AuthenticationMethod(METHOD.into()))
        );
        assert_eq!(response.data.as_ref(), output);
    }
    assert!(!connecting.is_finished());
    peer.send(connack(Some(METHOD), Some(b"server-proof")))
        .await
        .unwrap();
    assert!(connecting.await.unwrap().is_ok());
    assert_eq!(
        *trace.challenges.lock().unwrap(),
        vec![b"challenge-1".to_vec(), b"challenge-2".to_vec()]
    );
    assert_eq!(
        *trace.final_data.lock().unwrap(),
        vec![b"server-proof".to_vec()]
    );
    assert_eq!(trace.created.load(Ordering::SeqCst), 1);
    assert_eq!(trace.dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn zero_round_authentication_still_verifies_final_data() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let cfg = configured(&listener, &trace);
    let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
    let (mut peer, _) = accept(&listener).await;
    peer.send(connack(Some(METHOD), Some(b"server-proof")))
        .await
        .unwrap();
    assert!(connecting.await.unwrap().is_ok());
    assert!(trace.challenges.lock().unwrap().is_empty());
    assert_eq!(trace.final_data.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn rejected_final_data_preserves_previous_session_and_packet_ids() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let cfg = configured(&listener, &trace);
    let mut previous = Session::new(SessionConfig::new(SessionRole::Client));
    let actions = previous.handle(
        Event::Send(Message::new(
            TopicName::new("held").unwrap(),
            Bytes::from_static(b"inflight"),
            QoS::AtLeastOnce,
        )),
        std::time::Instant::now(),
    );
    let id = actions
        .iter()
        .find_map(|a| {
            if let Action::Send(Packet::Publish(p)) = a {
                p.packet_id
            } else {
                None
            }
        })
        .unwrap();
    let connecting = tokio::spawn(async move {
        let mut previous = Some(previous);
        let result = connect_once(&cfg, &mut previous).await;
        (result, previous, cfg)
    });
    let (mut peer, _) = accept(&listener).await;
    peer.send(connack(Some(METHOD), Some(b"private-invalid-proof")))
        .await
        .unwrap();
    let (result, mut previous, cfg) = connecting.await.unwrap();
    assert!(result.is_err());
    let error = result.err().unwrap().to_string();
    assert!(!error.contains("private-invalid-proof"));
    assert!(previous.is_some());
    assert!(
        timeout(Duration::from_secs(2), peer.next())
            .await
            .unwrap()
            .is_none()
    );
    let connecting = tokio::spawn(async move { connect_once(&cfg, &mut previous).await });
    let (mut peer, _) = accept(&listener).await;
    let mut ack = connack(Some(METHOD), Some(b"server-proof"));
    if let Packet::Connack(ack) = &mut ack {
        ack.session_present = true;
    }
    peer.send(ack).await.unwrap();
    let (_, actions) = connecting.await.unwrap().unwrap();
    assert!(actions.iter().any(
        |a| matches!(a, Action::Send(Packet::Publish(p)) if p.packet_id == Some(id) && p.dup)
    ));
    assert_eq!(trace.created.load(Ordering::SeqCst), 2);
    assert_eq!(trace.dropped.load(Ordering::SeqCst), 2);
}
