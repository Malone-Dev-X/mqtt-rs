use super::*;
use mqtt_proto::packet::Connack;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_util::codec::Framed;

#[tokio::test]
async fn command_bytes_are_bounded_before_the_engine_consumes_them() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "staging",
    );
    config.outbound_queue_max_bytes = Message::new(
        TopicName::new("command").unwrap(),
        bytes::Bytes::from(vec![0; 40]),
        QoS::AtLeastOnce,
    )
    .buffered_size();
    let (client, _events) = Client::connect(config).await.unwrap();
    let first_client = client.clone();
    let first = tokio::spawn(async move {
        first_client
            .publish("command", vec![0; 40], QoS::AtLeastOnce, false)
            .await
    });
    timeout(Duration::from_secs(1), async {
        while client.cmd_tx.capacity() == 256 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let result = timeout(
        Duration::from_millis(50),
        client.publish("command", vec![0; 40], QoS::AtLeastOnce, false),
    )
    .await;
    first.abort();
    client.disconnect().await;
    assert!(
        matches!(result, Ok(Err(ClientError::OutboundQueueFull { .. }))),
        "a second payload entered the command channel beyond its byte budget"
    );
}

async fn connection() -> Connection {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "events",
    );
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut peer = Framed::new(
            stream,
            mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V311),
        );
        assert!(matches!(peer.next().await, Some(Ok(Packet::Connect(_)))));
        peer.send(Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    });
    let (conn, _) = connect_once(&cfg, &mut None).await.unwrap();
    server.await.unwrap();
    conn
}

#[tokio::test]
async fn unread_message_and_completion_events_retain_their_byte_charges() {
    let mut conn = connection().await;
    let cfg = ClientConfig::default();
    let message = Message::new(
        TopicName::new("unread").unwrap(),
        bytes::Bytes::from(vec![0; 1024 * 1024]),
        QoS::AtMostOnce,
    );
    let count = mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES / message.buffered_size();
    for published in [false, true] {
        let (sender, mut receiver) = crate::event_queue::channel();
        let actions = || {
            vec![if published {
                Action::Notify(SessionNotice::Published {
                    packet_id: None,
                    message: message.clone(),
                })
            } else {
                Action::Deliver(message.clone())
            }]
        };
        for _ in 0..count {
            apply_actions(&mut conn, actions(), &sender, &cfg)
                .await
                .unwrap();
        }
        let blocked = timeout(
            Duration::from_millis(30),
            apply_actions(&mut conn, actions(), &sender, &cfg),
        )
        .await
        .is_err();
        assert!(
            blocked,
            "unread event payloads bypassed the byte limit; published={published}"
        );
        receiver.recv().await.unwrap();
        timeout(
            Duration::from_secs(1),
            apply_actions(&mut conn, actions(), &sender, &cfg),
        )
        .await
        .unwrap()
        .unwrap();
    }
}
