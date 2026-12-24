use super::*;

#[tokio::test]
async fn packet_ids_are_shared_by_publish_subscribe_and_unsubscribe() {
    for version in VERSIONS {
        for subscribe_first in [false, true] {
            let (client, mut peer) = connected_peer(version).await;
            let mut subscription = None;
            if subscribe_first {
                subscription = Some(subscribe(&client, &mut peer, "ids/sub").await);
            }
            client
                .publish("ids/pub", b"pending", QoS::AtLeastOnce, false)
                .await
                .unwrap();
            let Packet::Publish(publish) = next_packet(&mut peer).await else {
                panic!("expected PUBLISH");
            };
            let publish_id = publish.packet_id.unwrap();
            let (pending, subscribe_id) = match subscription {
                Some(request) => request,
                None => subscribe(&client, &mut peer, "ids/sub").await,
            };
            assert_ne!(publish_id, subscribe_id);
            let (unsubscribed, unsubscribe_id) =
                unsubscriptions::unsubscribe(&client, &mut peer).await;
            assert_ne!(unsubscribe_id, publish_id);
            assert_ne!(unsubscribe_id, subscribe_id);
            unsubscriptions::unsuback(&mut peer, unsubscribe_id, &[ReasonCode::Success]).await;
            completed(unsubscribed).await.unwrap();
            suback(&mut peer, subscribe_id, ReasonCode::GrantedQoS1).await;
            completed(pending).await.unwrap();
            client.disconnect().await;
        }
    }
}
