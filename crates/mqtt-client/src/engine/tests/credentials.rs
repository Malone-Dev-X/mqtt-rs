use super::*;
use mqtt_proto::packet::Connack;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_util::codec::Framed;

#[tokio::test]
async fn rejected_connect_surfaces_a_fatal_failure() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "rejected",
    );
    let (_client, mut events) = Client::connect(config).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V311),
    );
    let _ = timeout(Duration::from_secs(2), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::NotAuthorized,
        props: Properties::new(),
    }))
    .await
    .unwrap();

    let event = timeout(Duration::from_secs(2), events.recv())
        .await
        .unwrap();

    match event {
        Some(ClientEvent::ConnectFailed(failure)) => {
            assert_eq!(failure.reason, Some(ReasonCode::NotAuthorized));
        }
        other => panic!("expected ConnectFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn connect_uses_uri_credentials_unless_an_explicit_pair_is_configured() {
    for explicit in [
        None,
        Some(("configured", Some("explicit"))),
        Some(("configured", None)),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = ClientConfig::new(
            format!(
                "mqtt://uri%40user:uri%3Apass@{}",
                listener.local_addr().unwrap()
            ),
            "credentials",
        );
        if let Some((user, password)) = explicit {
            config.username = Some(user.into());
            config.password = password.map(str::to_owned);
        }
        let (client, mut events) = Client::connect(config).await.unwrap();
        let (stream, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut peer = Framed::new(
            stream,
            mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V311),
        );
        let Packet::Connect(connect) = timeout(Duration::from_secs(2), peer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        else {
            panic!("expected CONNECT");
        };
        let (user, password) = explicit.unwrap_or(("uri@user", Some("uri:pass")));
        assert_eq!(connect.username.as_deref(), Some(user));
        assert_eq!(connect.password.as_deref(), password.map(str::as_bytes));
        peer.send(Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert!(matches!(
            timeout(Duration::from_secs(2), events.recv())
                .await
                .unwrap(),
            Some(ClientEvent::Connected)
        ));
        client.disconnect().await;
    }
}
