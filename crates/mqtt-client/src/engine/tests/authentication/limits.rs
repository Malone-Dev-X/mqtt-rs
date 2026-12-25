use super::*;

struct InvalidData {
    initial: bool,
    fail: bool,
}

#[tokio::test]
async fn reauthentication_empty_data_and_invalid_callback_output() {
    for (initial, fail, challenge_sent) in [
        (false, false, false),
        (false, false, true),
        (true, false, false),
        (false, true, false),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let count = AtomicUsize::new(0);
        let cfg = configured(&listener, &Arc::new(Trace::default())).enhanced_auth(
            EnhancedAuth::new(METHOD, move || {
                let again = count.fetch_add(1, Ordering::SeqCst) > 0;
                Box::new(InvalidData {
                    initial: again && initial,
                    fail: again && fail,
                })
            }),
        );
        let (client, mut events) = Client::connect(cfg).await.unwrap();
        let (mut peer, _) = accept(&listener).await;
        peer.send(connack(Some(METHOD), None)).await.unwrap();
        assert!(matches!(events.recv().await, Some(ClientEvent::Connected)));
        let sender = client.clone();
        let pending = tokio::spawn(async move { sender.reauthenticate().await });
        if !initial && !fail {
            assert!(
                matches!(packet(&mut peer).await, Packet::Auth(a) if a.reason == ReasonCode::Reauthenticate && a.data.is_empty())
            );
            let reason = if challenge_sent {
                ReasonCode::ContinueAuthentication
            } else {
                ReasonCode::Success
            };
            peer.send(challenge(reason, Some(METHOD), b""))
                .await
                .unwrap();
        }
        let result = pending.await.unwrap();
        if initial || fail || challenge_sent {
            let err = result.unwrap_err();
            assert!(matches!(err, ClientError::ReauthenticationFailed));
            assert!(!format!("{err} {err:?}").contains("private"));
            assert!(
                timeout(Duration::from_secs(2), peer.next())
                    .await
                    .unwrap()
                    .is_none()
            );
        } else {
            result.unwrap();
        }
        client.disconnect().await;
    }
}

impl AuthSession for InvalidData {
    fn initial_data(&mut self) -> Result<Bytes, ClientError> {
        if self.fail {
            return Err(ClientError::Connect("private-initial-error".into()));
        }
        Ok(if self.initial {
            Bytes::from(vec![0; 65536])
        } else {
            Bytes::new()
        })
    }
    fn respond(&mut self, _: &[u8]) -> Result<Bytes, ClientError> {
        Ok(Bytes::from(vec![0; 65536]))
    }
    fn finish(&mut self, _: &[u8]) -> Result<(), ClientError> {
        Ok(())
    }
}

#[tokio::test]
async fn invalid_method_is_rejected_before_network_or_factory() {
    for method in ["bad\0method".to_owned(), "m".repeat(65536)] {
        let cfg = ClientConfig::new("invalid-uri", "invalid-method")
            .protocol_version(ProtocolVersion::V5)
            .enhanced_auth(EnhancedAuth::new(method, || {
                panic!("invalid method reached factory")
            }));
        assert!(matches!(
            connect_once(&cfg, &mut None).await,
            Err(ClientError::Proto(_))
        ));
        assert!(matches!(
            Client::connect(cfg).await,
            Err(ClientError::Proto(_))
        ));
    }
}

#[tokio::test]
async fn initial_callback_failure_and_oversized_data_send_no_connect() {
    for fail in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = configured(&listener, &Arc::new(Trace::default())).enhanced_auth(
            EnhancedAuth::new(METHOD, move || {
                Box::new(InvalidData {
                    initial: true,
                    fail,
                })
            }),
        );
        let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
        let (stream, _) = listener.accept().await.unwrap();
        let mut peer = Framed::new(
            stream,
            mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
        );
        assert!(
            matches!(connecting.await.unwrap(), Err(ClientError::Connect(crate::error::ClientConnectError::Opaque(error))) if error == "enhanced authentication failed")
        );
        assert!(peer.next().await.is_none());
    }
}

#[tokio::test]
async fn oversized_response_is_rejected_before_sending_auth() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = configured(&listener, &Arc::new(Trace::default())).enhanced_auth(EnhancedAuth::new(
        METHOD,
        || {
            Box::new(InvalidData {
                initial: false,
                fail: false,
            })
        },
    ));
    let connecting = tokio::spawn(async move { connect_once(&cfg, &mut None).await });
    let (mut peer, _) = accept(&listener).await;
    peer.send(challenge(
        ReasonCode::ContinueAuthentication,
        Some(METHOD),
        b"challenge-1",
    ))
    .await
    .unwrap();
    assert!(
        timeout(Duration::from_secs(1), connecting)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(peer.next().await.is_none());
}
