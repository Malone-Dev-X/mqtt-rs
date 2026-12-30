use super::*;

fn exchange(pid: u16, sequence: u64) -> Result<StoredOutbound, Box<dyn std::error::Error>> {
    Ok(StoredOutbound {
        publish: Publish::new(
            TopicName::new("exchange/topic")?,
            Bytes::from_static(b"payload"),
            QoS::AtLeastOnce,
        )
        .packet_id(Some(PacketId(pid))),
        phase: OutboundPhase::AwaitingPuback,
        sequence,
    })
}

fn inbound(pid: u16) -> Result<Publish, Box<dyn std::error::Error>> {
    Ok(Publish::new(
        TopicName::new("exchange/inbound")?,
        Bytes::from_static(b"payload"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(pid))))
}

#[test]
fn batch_exchange_clears_commit_once_and_rollback_on_failure() -> TestResult {
    let db = store(&Faults::new())?;
    let messages = RedbMessageStore { store: db.clone() };
    for pid in [1, 2, 3] {
        messages.put_outbound_state("client", &exchange(pid, u64::from(pid))?)?;
    }
    messages.put_outbound_state("other", &exchange(9, 9)?)?;
    for pid in [4, 5] {
        messages.put_inbound("client", &inbound(pid)?)?;
    }
    messages.put_inbound("other", &inbound(8)?)?;

    db.reset_commit_count();
    db.clear_outbound_batch("client", &[1, 3])?;
    assert_eq!(db.commit_count(), 1);
    let remaining = messages.list_outbound_state("client")?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].publish.packet_id, Some(PacketId(2)));
    assert_eq!(messages.list_outbound_state("other")?.len(), 1);
    assert_eq!(messages.list_inbound("client")?.len(), 2);

    db.reset_commit_count();
    db.clear_outbound_batch("client", &[])?;
    assert_eq!(db.commit_count(), 0);

    db.reset_commit_count();
    db.fail_next_commit();
    assert!(db.clear_exchanges("client").is_err());
    assert_eq!(db.commit_count(), 0);
    assert_eq!(messages.list_outbound_state("client")?.len(), 1);
    assert_eq!(messages.list_inbound("client")?.len(), 2);

    db.reset_commit_count();
    db.clear_exchanges("client")?;
    assert_eq!(db.commit_count(), 1);
    assert!(messages.list_outbound_state("client")?.is_empty());
    assert!(messages.list_inbound("client")?.is_empty());
    assert_eq!(messages.list_outbound_state("other")?.len(), 1);
    assert_eq!(messages.list_inbound("other")?.len(), 1);

    db.reset_commit_count();
    db.clear_exchanges("client")?;
    assert_eq!(db.commit_count(), 0);
    Ok(())
}
