use super::*;
use mqtt_session::session::{OutboundPhase, StoredOutbound};

fn store_pair(shared: &BrokerShared) {
    for size in [64, 1] {
        assert!(
            shared
                .messages
                .enqueue_offline(
                    "size",
                    &message(size),
                    None,
                    crate::store::OfflineLimits {
                        max_entries: 10,
                        max_bytes: 4096,
                        drop_old: false
                    }
                )
                .unwrap()
        );
    }
}

#[tokio::test]
async fn offline_discard_advances_to_fitting_entry_without_a_phantom_exchange() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    store_pair(&shared);
    let mut session = Session::new(SessionConfig::new(SessionRole::Server).max_packet_size(16));
    let (writer, reader) = tokio::io::duplex(4096);
    let mut writer = tokio_util::codec::FramedWrite::new(
        writer,
        MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    super::super::super::offline::replay_offline(
        &mut session,
        &shared,
        &identity(),
        &mut writer,
        &mut RecipientBuffers::new(),
    )
    .await
    .unwrap();
    let mut peer = Framed::new(reader, MqttCodec::with_default_limit(ProtocolVersion::V5));
    assert!(
        matches!(next(&mut peer).await, Some(Packet::Publish(p)) if p.payload.len() == 1 && p.packet_id == Some(PacketId(1)))
    );
    assert!(shared.messages.next_offline("size").unwrap().is_none());
    assert_eq!(
        shared.messages.list_outbound_state("size").unwrap().len(),
        1
    );
}

#[tokio::test]
async fn restored_publish_is_removed_but_awaiting_pubcomp_keeps_pubrel() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    for (id, size, phase) in [
        (1, 64, OutboundPhase::AwaitingPuback),
        (2, 64, OutboundPhase::AwaitingPubcomp),
        (3, 1, OutboundPhase::AwaitingPuback),
    ] {
        shared
            .messages
            .put_outbound_state(
                "size",
                &StoredOutbound {
                    publish: Publish::new(
                        TopicName::new("t").unwrap(),
                        Bytes::from(vec![0; size]),
                        if id == 2 {
                            QoS::ExactlyOnce
                        } else {
                            QoS::AtLeastOnce
                        },
                    )
                    .packet_id(Some(PacketId(id))),
                    phase,
                    sequence: u64::from(id),
                },
            )
            .unwrap();
    }
    let mut session = Session::new(SessionConfig::new(SessionRole::Server).max_packet_size(16));
    let actions =
        super::super::super::persistence::restore_exchanges(&shared, "size", &mut session)
            .await
            .unwrap();
    assert_eq!(
        shared.messages.list_outbound_state("size").unwrap().len(),
        2
    );
    assert_eq!(session.outbound_inflight(), 2);
    let packets: Vec<_> = actions
        .into_iter()
        .filter_map(|a| {
            if let Action::Send(p) = a {
                Some(p)
            } else {
                None
            }
        })
        .collect();
    assert!(
        matches!(packets.as_slice(), [Packet::Pubrel(r), Packet::Publish(p)] if r.packet_id == PacketId(2) && p.packet_id == Some(PacketId(3)))
    );
}
