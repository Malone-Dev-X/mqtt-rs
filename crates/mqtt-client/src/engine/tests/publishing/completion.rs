use super::*;

#[tokio::test]
async fn qos0_success_emits_a_publication_event() {
    let (client, mut peer, mut events) = connected_peer(ProtocolVersion::V5).await;
    assert_eq!(
        client
            .publish("written", b"complete", QoS::AtMostOnce, true)
            .await
            .unwrap(),
        PublishResult::Sent
    );
    assert!(
        matches!(next_packet(&mut peer).await, Packet::Publish(p) if p.payload.as_ref() == b"complete")
    );
    let event = timeout(Duration::from_secs(2), events.recv()).await;
    assert!(
        matches!(event, Ok(Some(ClientEvent::Published { .. }))),
        "successful QoS 0 write must complete: {event:?}"
    );
    client.disconnect().await;
}
