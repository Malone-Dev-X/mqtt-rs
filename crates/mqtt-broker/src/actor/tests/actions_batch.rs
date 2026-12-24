use super::*;
use futures::{SinkExt, StreamExt};
use mqtt_proto::{PacketId, TopicName};

#[tokio::test]
async fn retained_refusal_does_not_leak_into_the_next_action_batch()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        retained_max_entries: 1,
        ..BrokerConfig::default()
    })?;
    let occupied = TopicName::new("batch/occupied")?;
    shared.retained.set(
        &occupied,
        Some(RetainedMessage::new(
            occupied.clone(),
            Bytes::from_static(b"old"),
            1,
        )),
    )?;
    let (mut peer, task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "batches")).await;
    for (pid, retain, expected) in [
        (1, true, ReasonCode::QuotaExceeded),
        (2, false, ReasonCode::Success),
    ] {
        peer.send(Packet::Publish(
            Publish::new(
                TopicName::new("batch/new")?,
                Bytes::from_static(b"new"),
                QoS::AtLeastOnce,
            )
            .packet_id(Some(PacketId(pid)))
            .retain(retain),
        ))
        .await?;
        let reply = tokio::time::timeout(Duration::from_secs(1), peer.next())
            .await?
            .ok_or("disconnected before ACK")??;
        let Packet::Puback(ack) = reply else {
            return Err(format!("expected PUBACK: {reply:?}").into());
        };
        assert_eq!(ack.packet_id, PacketId(pid));
        assert_eq!(ack.reason, expected);
    }
    assert!(
        shared
            .retained
            .get(&TopicName::new("batch/new")?)?
            .is_none()
    );
    assert_eq!(
        shared
            .retained
            .get(&occupied)?
            .ok_or("old value lost")?
            .payload,
        Bytes::from_static(b"old")
    );
    drop(peer);
    task.await?;
    Ok(())
}
