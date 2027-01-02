use super::*;
use mqtt_proto::packet::Connack;
use mqtt_proto::properties::{Properties, Property};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_util::codec::Framed;

type Peer = Framed<TcpStream, mqtt_codec::MqttCodec>;
type Events = crate::EventReceiver;

async fn next_packet(peer: &mut Peer) -> Packet {
    timeout(Duration::from_secs(2), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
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
async fn reconnect_uses_assigned_client_identifier() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(format!("mqtt://{}", listener.local_addr().unwrap()), "")
        .protocol_version(ProtocolVersion::V5)
        .clean_start(false)
        .session_expiry_interval(Some(60))
        .reconnect_initial(Duration::from_millis(10))
        .reconnect_max(Duration::from_millis(10));
    let (client, mut events) = Client::connect(cfg).await.unwrap();

    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    match next_packet(&mut peer).await {
        Packet::Connect(connect) => assert!(connect.client_id.is_empty()),
        other => panic!("expected initial CONNECT, got {other:?}"),
    }
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props: [Property::AssignedClientIdentifier("assigned-id".into())]
            .into_iter()
            .collect(),
    }))
    .await
    .unwrap();
    next_connected(&mut events).await;
    drop(peer);

    let (stream, _) = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    match next_packet(&mut peer).await {
        Packet::Connect(connect) => {
            assert_eq!(connect.client_id, "assigned-id");
            assert!(!connect.clean_start);
        }
        other => panic!("expected reconnect CONNECT, got {other:?}"),
    }
    peer.send(Packet::Connack(Connack {
        session_present: true,
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    next_connected(&mut events).await;
    client.disconnect().await;
}

#[tokio::test]
async fn persisted_assigned_client_identifier_is_reused_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(format!("mqtt://{}", listener.local_addr().unwrap()), "")
        .protocol_version(ProtocolVersion::V5)
        .clean_start(false)
        .session_expiry_interval(Some(60))
        .reconnect_initial(Duration::from_millis(10))
        .reconnect_max(Duration::from_millis(10))
        .persistence_path(dir.path().join("client.dat"));

    let (client, mut events) = Client::connect(cfg.clone()).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    match next_packet(&mut peer).await {
        Packet::Connect(connect) => assert!(connect.client_id.is_empty()),
        other => panic!("expected initial CONNECT, got {other:?}"),
    }
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props: [Property::AssignedClientIdentifier("persisted-id".into())]
            .into_iter()
            .collect(),
    }))
    .await
    .unwrap();
    next_connected(&mut events).await;
    client.disconnect().await;
    drop(peer);

    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    match next_packet(&mut peer).await {
        Packet::Connect(connect) => {
            assert_eq!(connect.client_id, "persisted-id");
            assert!(!connect.clean_start);
        }
        other => panic!("expected resumed CONNECT, got {other:?}"),
    }
    peer.send(Packet::Connack(Connack {
        session_present: true,
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    next_connected(&mut events).await;
    client.disconnect().await;
}

#[tokio::test]
async fn clean_start_clears_persisted_assigned_client_identifier() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(format!("mqtt://{}", listener.local_addr().unwrap()), "")
        .protocol_version(ProtocolVersion::V5)
        .clean_start(false)
        .session_expiry_interval(Some(60))
        .reconnect_initial(Duration::from_millis(10))
        .reconnect_max(Duration::from_millis(10))
        .persistence_path(dir.path().join("client.dat"));

    let (client, mut events) = Client::connect(cfg.clone()).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    assert!(matches!(next_packet(&mut peer).await, Packet::Connect(_)));
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props: [Property::AssignedClientIdentifier("old-id".into())]
            .into_iter()
            .collect(),
    }))
    .await
    .unwrap();
    next_connected(&mut events).await;
    client.disconnect().await;
    drop(peer);

    let (client, mut events) = Client::connect(ClientConfig {
        clean_start: true,
        ..cfg
    })
    .await
    .unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    match next_packet(&mut peer).await {
        Packet::Connect(connect) => {
            assert!(connect.client_id.is_empty());
            assert!(connect.clean_start);
        }
        other => panic!("expected fresh CONNECT, got {other:?}"),
    }
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props: [Property::AssignedClientIdentifier("new-id".into())]
            .into_iter()
            .collect(),
    }))
    .await
    .unwrap();
    next_connected(&mut events).await;
    client.disconnect().await;
}

#[tokio::test]
async fn assigned_identifier_must_match_empty_request_and_be_nonempty() {
    for (requested, assigned) in [("fixed", "other"), ("", "")] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = ClientConfig::new(
            format!("mqtt://{}", listener.local_addr().unwrap()),
            requested,
        )
        .protocol_version(ProtocolVersion::V5);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut peer = Framed::new(
                stream,
                mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
            );
            assert!(matches!(next_packet(&mut peer).await, Packet::Connect(_)));
            peer.send(Packet::Connack(Connack {
                session_present: false,
                reason: ReasonCode::Success,
                props: [Property::AssignedClientIdentifier(assigned.into())]
                    .into_iter()
                    .collect(),
            }))
            .await
            .unwrap();
        });
        let error = connect_once(&cfg, &mut None).await.err();
        assert!(
            matches!(error, Some(ClientError::ProtocolViolation)),
            "requested={requested:?}, assigned={assigned:?}: {error:?}"
        );
        server.await.unwrap();
    }
}

#[tokio::test]
async fn session_present_with_clean_start_is_protocol_violation() {
    for version in [ProtocolVersion::V311, ProtocolVersion::V5] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = ClientConfig::new(
            format!("mqtt://{}", listener.local_addr().unwrap()),
            "clean-start",
        )
        .protocol_version(version)
        .clean_start(true);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut peer = Framed::new(stream, mqtt_codec::MqttCodec::with_default_limit(version));
            assert!(matches!(next_packet(&mut peer).await, Packet::Connect(_)));
            peer.send(Packet::Connack(Connack {
                session_present: true,
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await
            .unwrap();
        });
        let error = connect_once(&cfg, &mut None).await.err();
        assert!(
            matches!(error, Some(ClientError::ProtocolViolation)),
            "version={version:?}: {error:?}"
        );
        server.await.unwrap();
    }
}
