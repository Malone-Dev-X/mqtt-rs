use super::*;
use mqtt_proto::packet::{SubackEntry, UnsubackReason};
use tokio::time::timeout;

fn invalid_v5_inbound_packets(version: ProtocolVersion) -> Vec<Packet> {
    vec![
        Packet::Connect(Connect::new(version, "second-client")),
        Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }),
        Packet::Suback(Suback {
            packet_id: PacketId(1),
            entries: vec![SubackEntry {
                reason: ReasonCode::Success,
            }],
            props: Properties::new(),
        }),
        Packet::Unsuback(mqtt_proto::packet::Unsuback {
            packet_id: PacketId(1),
            entries: vec![UnsubackReason {
                reason: ReasonCode::Success,
            }],
            props: Properties::new(),
        }),
        Packet::Pingresp,
    ]
}

async fn expect_closed(
    read: &mut FramedRead<tokio::net::tcp::OwnedReadHalf, MqttCodec>,
    context: &str,
) {
    let end = timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap_or_else(|_| panic!("{context}: connection did not close"));
    assert!(
        end.is_none() || matches!(end, Some(Err(_))),
        "{context}: expected closed connection, got {end:?}"
    );
}

#[tokio::test]
async fn second_connect_and_server_only_packets_close_connection() {
    let addr = spawn_broker().await;
    for (index, packet) in invalid_v5_inbound_packets(ProtocolVersion::V5)
        .into_iter()
        .enumerate()
    {
        let (mut read, mut write) = connect_client_v5(&addr, &format!("bad-v5-{index}")).await;
        write.send(packet).await.unwrap();
        match timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap_or_else(|_| panic!("v5 index {index}: no DISCONNECT"))
            .unwrap()
            .unwrap()
        {
            Packet::Disconnect(disconnect) => {
                assert_eq!(disconnect.reason, ReasonCode::ProtocolError);
            }
            other => panic!("v5 index {index}: expected DISCONNECT, got {other:?}"),
        }
        expect_closed(&mut read, &format!("v5 index {index}")).await;
    }

    for (index, packet) in invalid_v5_inbound_packets(ProtocolVersion::V311)
        .into_iter()
        .enumerate()
    {
        let (mut read, mut write) = connect_client(&addr, &format!("bad-v311-{index}")).await;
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
        write.send(packet).await.unwrap();
        expect_closed(&mut read, &format!("v311 index {index}")).await;
    }
}
