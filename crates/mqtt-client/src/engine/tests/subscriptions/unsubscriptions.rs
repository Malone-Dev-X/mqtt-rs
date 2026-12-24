use super::*;
use mqtt_proto::packet::{Unsuback, UnsubackReason};

pub(super) async fn unsubscribe(client: &Client, peer: &mut Peer) -> (Pending, PacketId) {
    let client = client.clone();
    let pending = tokio::spawn(async move { client.unsubscribe("unsuback/filter").await });
    let Packet::Unsubscribe(request) = next_packet(peer).await else {
        panic!("expected UNSUBSCRIBE");
    };
    (pending, request.packet_id)
}

pub(super) async fn unsuback(peer: &mut Peer, packet_id: PacketId, reasons: &[ReasonCode]) {
    peer.send(Packet::Unsuback(Unsuback {
        packet_id,
        entries: reasons
            .iter()
            .map(|&reason| UnsubackReason { reason })
            .collect(),
        props: Properties::new(),
    }))
    .await
    .unwrap();
}

async fn waiting(pending: &mut Pending) {
    assert!(
        timeout(Duration::from_millis(50), pending).await.is_err(),
        "unsubscribe returned before its matching UNSUBACK"
    );
}

#[tokio::test]
async fn unsubscribe_waits_for_matching_unsuback_in_every_version() {
    for version in VERSIONS {
        let (client, mut peer) = connected_peer(version).await;
        let (mut pending, id) = unsubscribe(&client, &mut peer).await;
        waiting(&mut pending).await;
        unsuback(&mut peer, PacketId(id.0 + 1), &[ReasonCode::Success]).await;
        suback(&mut peer, id, ReasonCode::Success).await;
        waiting(&mut pending).await;
        unsuback(&mut peer, id, &[ReasonCode::Success]).await;
        completed(pending).await.unwrap();
        client.disconnect().await;
    }
}

#[tokio::test]
async fn unsubscribe_reports_broker_rejection() {
    let (client, mut peer) = connected_peer(ProtocolVersion::V5).await;
    let (pending, id) = unsubscribe(&client, &mut peer).await;
    unsuback(&mut peer, id, &[ReasonCode::NotAuthorized]).await;
    let error = completed(pending)
        .await
        .expect_err("broker rejected UNSUBSCRIBE");
    assert!(error.to_string().contains("NotAuthorized"));
    client.disconnect().await;
}

#[tokio::test]
async fn unsubscribe_accepts_no_subscription_existed() {
    let (client, mut peer) = connected_peer(ProtocolVersion::V5).await;
    let (pending, id) = unsubscribe(&client, &mut peer).await;
    unsuback(&mut peer, id, &[ReasonCode::NoSubscriptionExisted]).await;
    completed(pending).await.unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn concurrent_unsubscriptions_complete_in_ack_order() {
    let (client, mut peer) = connected_peer(ProtocolVersion::V5).await;
    let (mut first, first_id) = unsubscribe(&client, &mut peer).await;
    let (second, second_id) = unsubscribe(&client, &mut peer).await;
    assert_ne!(first_id, second_id);
    unsuback(&mut peer, second_id, &[ReasonCode::Success]).await;
    completed(second).await.unwrap();
    waiting(&mut first).await;
    unsuback(&mut peer, first_id, &[ReasonCode::Success]).await;
    completed(first).await.unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn unsubscribe_rejects_mismatched_reason_count() {
    let (client, mut peer) = connected_peer(ProtocolVersion::V5).await;
    let (pending, id) = unsubscribe(&client, &mut peer).await;
    unsuback(&mut peer, id, &[ReasonCode::Success, ReasonCode::Success]).await;
    assert!(completed(pending).await.is_err());
    client.disconnect().await;
}

#[tokio::test]
async fn disconnect_releases_pending_unsubscription() {
    let (client, mut peer) = connected_peer(ProtocolVersion::V5).await;
    let (pending, _) = unsubscribe(&client, &mut peer).await;
    drop(peer);
    assert!(completed(pending).await.is_err());
    drop(client);
}

#[tokio::test]
async fn unsubscribe_times_out_when_unsuback_is_missing() {
    let (client, mut peer) = connected_peer(ProtocolVersion::V5).await;
    let (pending, _) = unsubscribe(&client, &mut peer).await;
    let error = timeout(Duration::from_secs(12), pending)
        .await
        .unwrap()
        .unwrap()
        .expect_err("missing UNSUBACK must time out");
    assert!(error.to_string().contains("UNSUBACK"));
    client.disconnect().await;
}
