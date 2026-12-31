use super::*;
use mqtt_proto::Property;

#[tokio::test]
async fn clean_start_and_session_expiry_matrix_matches_registry_state() -> TestResult {
    for clean_start in [false, true] {
        for expiry in [None, Some(0), Some(60), Some(u32::MAX)] {
            let shared = default_shared(BrokerConfig::default())?;
            check_session_expiry_combo(shared, clean_start, expiry).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn disconnect_zero_expiry_discards_both_exchange_directions() -> TestResult {
    let shared = default_shared(BrokerConfig::default())?;
    let mut peer = Peer::connect(shared.clone(), true, false).await?;
    peer.io
        .send(Packet::Publish(publish(42, QoS::ExactlyOnce)?))
        .await?;
    assert!(matches!(peer.next().await?, Packet::Pubrec(_)));
    shared.messages.put_outbound_state(
        "saved",
        &StoredOutbound::from_publish(publish(42, QoS::AtLeastOnce)?),
    )?;
    peer.finish([Property::SessionExpiryInterval(0)].into_iter().collect())
        .await?;
    assert!(
        shared.sessions.load_session("saved")?.is_none(),
        "DISCONNECT expiry 0 must discard the session"
    );
    assert!(shared.messages.list_inbound("saved")?.is_empty());
    assert!(shared.messages.list_outbound("saved")?.is_empty());
    Peer::connect(shared, false, false).await?.close().await
}

#[tokio::test]
async fn disconnect_updates_the_retained_session_expiry() -> TestResult {
    let shared = default_shared(BrokerConfig::default())?;
    let peer = Peer::connect(shared.clone(), true, false).await?;
    peer.finish([Property::SessionExpiryInterval(2)].into_iter().collect())
        .await?;
    let session = shared
        .sessions
        .load_session("saved")?
        .ok_or("session missing")?;
    let remaining = session
        .expiry_at
        .ok_or("expiry anchor missing")?
        .duration_since(std::time::Instant::now());
    assert!(
        remaining <= std::time::Duration::from_secs(2),
        "DISCONNECT interval must replace CONNECT interval: {remaining:?}"
    );
    Ok(())
}
