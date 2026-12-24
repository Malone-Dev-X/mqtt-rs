use super::*;

#[tokio::test]
async fn qos1_out_of_order_acks_preserve_publication_ids() {
    for version in VERSIONS {
        let (client, mut peer, mut events) = connected_peer(version).await;
        let ids = [
            publish(&client, &mut peer, QoS::AtLeastOnce).await,
            publish(&client, &mut peer, QoS::AtLeastOnce).await,
        ];
        assert_ne!(ids[0], ids[1]);
        assert_no_event(&mut events).await;
        for packet_id in ids.into_iter().rev() {
            peer.send(Packet::Puback(Puback {
                packet_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await
            .unwrap();
            assert_published(&mut events, packet_id).await;
        }
        assert_no_event(&mut events).await;
        client.disconnect().await;
    }
}

#[tokio::test]
async fn qos2_out_of_order_acks_preserve_publication_ids() {
    for version in VERSIONS {
        let (client, mut peer, mut events) = connected_peer(version).await;
        let ids = [
            publish(&client, &mut peer, QoS::ExactlyOnce).await,
            publish(&client, &mut peer, QoS::ExactlyOnce).await,
        ];
        assert_ne!(ids[0], ids[1]);
        for packet_id in ids.into_iter().rev() {
            peer.send(Packet::Pubrec(Pubrec {
                packet_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await
            .unwrap();
            assert!(
                matches!(next_packet(&mut peer).await, Packet::Pubrel(p) if p.packet_id == packet_id)
            );
        }
        assert_no_event(&mut events).await;
        for packet_id in ids.into_iter().rev() {
            peer.send(Packet::Pubcomp(Pubcomp {
                packet_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await
            .unwrap();
            assert_published(&mut events, packet_id).await;
        }
        assert_no_event(&mut events).await;
        client.disconnect().await;
    }
}
