use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

#[tokio::test]
async fn invalid_connect_client_ids_receive_connack_before_close() {
    let addr = spawn_broker().await;
    for (version, clean_start) in [
        (ProtocolVersion::V311, false),
        (ProtocolVersion::V31, true),
        (ProtocolVersion::V31, false),
    ] {
        let stream = TcpStream::connect(&addr).await.unwrap();
        let (rd, wr) = stream.into_split();
        let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(version));
        write
            .send(Packet::Connect(
                Connect::new(version, "").clean_start(clean_start),
            ))
            .await
            .unwrap();
        let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(version));
        let ack = timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap_or_else(|_| panic!("{version:?}/{clean_start}: no CONNACK"))
            .unwrap()
            .unwrap();
        match ack {
            Packet::Connack(Connack {
                session_present,
                reason,
                ..
            }) => {
                assert!(!session_present);
                assert_eq!(reason, ReasonCode::ClientIdNotValid, "{version:?}");
            }
            other => panic!("{version:?}/{clean_start}: expected CONNACK, got {other:?}"),
        }
        let end = timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap_or_else(|_| panic!("{version:?}/{clean_start}: connection stayed open"));
        assert!(
            end.is_none() || matches!(end, Some(Err(_))),
            "{version:?}/{clean_start}: expected close, got {end:?}"
        );
    }
}

fn raw_connect(name: &[u8], level: u8) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&(name.len() as u16).to_be_bytes());
    body.extend_from_slice(name);
    body.push(level);
    body.push(0x02); // Clean Start
    body.extend_from_slice(&60u16.to_be_bytes());
    body.extend_from_slice(&1u16.to_be_bytes());
    body.push(b'x');
    let mut frame = vec![0x10, body.len() as u8];
    frame.extend_from_slice(&body);
    frame
}

#[tokio::test]
async fn password_without_username_is_rejected_only_before_mqtt5() {
    let addr = spawn_broker().await;
    for version in [ProtocolVersion::V31, ProtocolVersion::V311] {
        let stream = TcpStream::connect(&addr).await.unwrap();
        let (rd, wr) = stream.into_split();
        let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(version));
        let mut connect = Connect::new(version, "password-only-v3");
        connect.password = Some(Bytes::from_static(b"pw"));
        write.send(Packet::Connect(connect)).await.unwrap();
        let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(version));
        let end = timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap_or_else(|_| panic!("{version:?}: connection stayed open"));
        assert!(
            end.is_none() || matches!(end, Some(Err(_))),
            "{version:?}: expected close without CONNACK, got {end:?}"
        );
    }

    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let mut connect = Connect::new(ProtocolVersion::V5, "password-only-v5");
    connect.password = Some(Bytes::from_static(b"pw"));
    write.send(Packet::Connect(connect)).await.unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    match timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Connack(ack) => assert_eq!(ack.reason, ReasonCode::Success),
        other => panic!("expected v5 CONNACK Success, got {other:?}"),
    }
}

#[tokio::test]
async fn unsupported_connect_protocol_level_receives_connack_before_close() {
    let addr = spawn_broker().await;
    for (name, level) in [
        (b"MQTT".as_slice(), 6),
        (b"MQTT".as_slice(), 3),
        (b"MQIsdp".as_slice(), 4),
    ] {
        let mut stream = TcpStream::connect(&addr).await.unwrap();
        stream.write_all(&raw_connect(name, level)).await.unwrap();
        let mut ack = [0u8; 4];
        timeout(Duration::from_secs(2), stream.read_exact(&mut ack))
            .await
            .unwrap_or_else(|_| panic!("{name:?}/{level}: no CONNACK"))
            .unwrap();
        assert_eq!(ack, [0x20, 0x02, 0x00, 0x01], "{name:?}/{level}");
        let read = timeout(Duration::from_secs(2), stream.read(&mut [0u8; 4]))
            .await
            .unwrap_or_else(|_| panic!("{name:?}/{level}: connection stayed open"))
            .unwrap();
        assert_eq!(read, 0, "{name:?}/{level}: expected EOF");
    }

    let mut stream = TcpStream::connect(&addr).await.unwrap();
    stream.write_all(&raw_connect(b"BAD!", 4)).await.unwrap();
    let read = timeout(Duration::from_secs(2), stream.read(&mut [0u8; 4]))
        .await
        .unwrap();
    assert!(
        matches!(read, Ok(0) | Err(_)),
        "unknown protocol names must close without CONNACK, got {read:?}"
    );
}
