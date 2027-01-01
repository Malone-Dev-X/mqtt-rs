use super::*;
use mqtt_proto::packet::Pubrec;
use tokio::time::timeout;

async fn expect_disconnect(addr: &str, reason: ReasonCode, raw: &[u8]) {
    let (mut read, mut write) = connect_client_v5(addr, "reason-probe").await;
    write.get_mut().write_all(raw).await.unwrap();
    match timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap_or_else(|_| panic!("no DISCONNECT for {raw:02x?}"))
        .unwrap()
        .unwrap()
    {
        Packet::Disconnect(disconnect) => assert_eq!(disconnect.reason, reason),
        other => panic!("expected DISCONNECT {reason:?}, got {other:?}"),
    }
    let end = timeout(Duration::from_secs(2), read.next()).await.unwrap();
    assert!(end.is_none() || matches!(end, Some(Err(_))));
}

#[tokio::test]
async fn protocol_violations_send_specific_disconnect_reasons() {
    let addr = spawn_broker().await;
    // PUBLISH QoS1 packet id 0.
    expect_disconnect(
        &addr,
        ReasonCode::ProtocolError,
        &[0x32, 0x07, 0, 1, b'a', 0, 0, 0, b'x'],
    )
    .await;
    // PUBLISH with Session Expiry Interval property (disallowed on PUBLISH).
    expect_disconnect(
        &addr,
        ReasonCode::ProtocolError,
        &[0x30, 0x0a, 0, 1, b'a', 0x05, 0x11, 0, 0, 0, 1, b'x'],
    )
    .await;
    // PUBLISH Payload Format Indicator = 2.
    expect_disconnect(
        &addr,
        ReasonCode::ProtocolError,
        &[0x30, 0x07, 0, 1, b'a', 0x02, 0x01, 0x02, b'x'],
    )
    .await;
    // PUBLISH with duplicate Topic Alias properties.
    expect_disconnect(
        &addr,
        ReasonCode::ProtocolError,
        &[0x30, 0x0b, 0, 1, b'a', 0x06, 0x23, 0, 1, 0x23, 0, 2, b'x'],
    )
    .await;
    // PUBLISH Topic Alias = 0.
    expect_disconnect(
        &addr,
        ReasonCode::TopicAliasInvalid,
        &[0x30, 0x08, 0, 1, b'a', 0x03, 0x23, 0, 0, b'x'],
    )
    .await;
    // SUBSCRIBE with No Local on a shared filter.
    expect_disconnect(
        &addr,
        ReasonCode::ProtocolError,
        &[
            0x82, 0x10, 0, 1, 0, 0, 10, b'$', b's', b'h', b'a', b'r', b'e', b'/', b'g', b'/', b'a',
            5,
        ],
    )
    .await;
    // SUBSCRIBE requested QoS 3.
    expect_disconnect(
        &addr,
        ReasonCode::ProtocolError,
        &[0x82, 0x07, 0, 1, 0, 0, 1, b'a', 3],
    )
    .await;
    // SUBSCRIBE Retain Handling 3.
    expect_disconnect(
        &addr,
        ReasonCode::ProtocolError,
        &[0x82, 0x07, 0, 1, 0, 0, 1, b'a', 0x31],
    )
    .await;
    // SUBSCRIBE Subscription Identifier 0.
    expect_disconnect(
        &addr,
        ReasonCode::ProtocolError,
        &[0x82, 0x09, 0, 1, 2, 0x0b, 0, 0, 1, b'a', 1],
    )
    .await;
    // SUBSCRIBE duplicate Subscription Identifier properties.
    expect_disconnect(
        &addr,
        ReasonCode::ProtocolError,
        &[0x82, 0x0b, 0, 1, 4, 0x0b, 1, 0x0b, 2, 0, 1, b'a', 1],
    )
    .await;
    // PUBACK with a reason code not allowed for PUBACK.
    expect_disconnect(&addr, ReasonCode::ProtocolError, &[0x40, 0x03, 0, 1, 0x01]).await;
}

#[tokio::test]
async fn unknown_pubrec_releases_with_packet_id_not_found() {
    let addr = spawn_broker().await;
    let (mut read, mut write) = connect_client_v5(&addr, "unknown-pubrec").await;
    write
        .send(Packet::Pubrec(Pubrec {
            packet_id: PacketId(77),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Pubrel(rel) => {
            assert_eq!(rel.packet_id, PacketId(77));
            assert_eq!(rel.reason, ReasonCode::PacketIdNotFound);
        }
        other => panic!("expected PUBREL PacketIdNotFound, got {other:?}"),
    }

    let (mut read, mut write) = connect_client(&addr, "unknown-pubrec-v3").await;
    assert!(matches!(
        timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Packet::Connack(Connack {
            reason: ReasonCode::Success,
            ..
        })
    ));
    write
        .send(Packet::Pubrec(mqtt_proto::packet::Pubrec {
            packet_id: PacketId(78),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Pubrel(rel) => assert_eq!(rel.packet_id, PacketId(78)),
        other => panic!("expected v3 PUBREL, got {other:?}"),
    }
}
