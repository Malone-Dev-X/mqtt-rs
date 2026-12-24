use super::*;

struct InvalidData {
    initial: bool,
    fail: bool,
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
