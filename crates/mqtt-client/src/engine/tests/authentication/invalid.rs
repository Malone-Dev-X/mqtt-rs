use super::*;

#[tokio::test]
async fn invalid_auth_packets_do_not_reach_the_algorithm() {
    use mqtt_proto::packet::Publish;
    let packets = [
        challenge(ReasonCode::ContinueAuthentication, None, b"challenge-1"),
        challenge(
            ReasonCode::ContinueAuthentication,
            Some("other"),
            b"challenge-1",
        ),
        challenge(ReasonCode::Success, Some(METHOD), b"challenge-1"),
        challenge(ReasonCode::Reauthenticate, Some(METHOD), b"challenge-1"),
        Packet::Pingreq,
        Packet::Publish(Publish::new(
            TopicName::new("private-topic").unwrap(),
            Bytes::from_static(b"private-unexpected-payload"),
            QoS::AtMostOnce,
        )),
    ];
    for input in packets {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let trace = Arc::new(Trace::default());
        let cfg = configured(&listener, &trace);
        let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
        let (mut peer, _) = accept(&listener).await;
        peer.send(input).await.unwrap();
        let error = connecting.await.unwrap().err().unwrap();
        assert!(matches!(error, ClientError::ProtocolViolation));
        assert!(!error.to_string().contains("private"));
        assert!(trace.challenges.lock().unwrap().is_empty());
        assert!(trace.final_data.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn successful_connack_requires_the_original_method_before_final_validation() {
    for method in [None, Some("other")] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let trace = Arc::new(Trace::default());
        let cfg = configured(&listener, &trace);
        let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
        let (mut peer, _) = accept(&listener).await;
        peer.send(connack(method, Some(b"server-proof")))
            .await
            .unwrap();
        assert!(matches!(
            connecting.await.unwrap(),
            Err(ClientError::ProtocolViolation)
        ));
        assert!(trace.final_data.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn unsolicited_authentication_is_rejected_without_configuration() {
    for input in [
        challenge(
            ReasonCode::ContinueAuthentication,
            Some(METHOD),
            b"private-challenge",
        ),
        connack(Some(METHOD), None),
        connack(None, Some(b"private-proof")),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = configured(&listener, &Arc::new(Trace::default()));
        cfg.enhanced_auth = None;
        let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
        let (mut peer, _) = accept(&listener).await;
        peer.send(input).await.unwrap();
        assert!(matches!(
            connecting.await.unwrap(),
            Err(ClientError::ProtocolViolation)
        ));
    }
}

#[tokio::test]
async fn failure_connack_preserves_reason_without_method_echo() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let cfg = configured(&listener, &trace);
    let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
    let (mut peer, _) = accept(&listener).await;
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::NotAuthorized,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert!(matches!(
        connecting.await.unwrap(),
        Err(ClientError::Rejected {
            reason: ReasonCode::NotAuthorized
        })
    ));
    assert!(trace.final_data.lock().unwrap().is_empty());
}

#[tokio::test]
async fn legacy_protocol_rejects_enhanced_auth_before_network_or_factory() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    for version in [ProtocolVersion::V31, ProtocolVersion::V311] {
        let mut cfg = configured(&listener, &trace).protocol_version(version);
        cfg.uri = "invalid-uri".into();
        assert!(
            matches!(connect_once(&cfg, &mut None).await, Err(ClientError::Connect(crate::error::ClientConnectError::Opaque(message))) if message == "enhanced authentication requires MQTT 5")
        );
        assert!(
            matches!(Client::connect(cfg).await, Err(ClientError::Connect(crate::error::ClientConnectError::Opaque(message))) if message == "enhanced authentication requires MQTT 5")
        );
    }
    assert_eq!(trace.created.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn zero_queue_byte_budgets_are_rejected_before_connect() {
    for zero_outbound in [true, false] {
        let mut cfg = ClientConfig::new("invalid-uri", "zero-budget");
        if zero_outbound {
            cfg.outbound_queue_max_bytes = 0;
        } else {
            cfg.offline_queue_max_bytes = 0;
        }
        let error = Client::connect(cfg).await.err().unwrap();
        assert!(matches!(
            error,
            ClientError::Proto(mqtt_proto::ProtoError::MalformedProperty(_))
        ));
    }
}

#[test]
fn enhanced_auth_debug_does_not_construct_or_expose_exchange_data() {
    let cfg = ClientConfig::default().enhanced_auth(EnhancedAuth::new("private-method", || {
        panic!("Debug must not invoke the factory")
    }));
    let debug = format!("{cfg:?}");
    assert!(!debug.contains("private-method"));
    assert!(debug.contains("EnhancedAuth"));
}
