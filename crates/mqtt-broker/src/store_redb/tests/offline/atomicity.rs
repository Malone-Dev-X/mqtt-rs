use super::*;

#[test]
fn offline_commit_failure_preserves_entries_and_metadata() -> TestResult {
    let db = store(&Faults::new())?;
    let messages = RedbMessageStore { store: db.clone() };
    let client = "commit";
    let m0 = queue_message("t/x", 8)?;
    let m1 = queue_message("t/x", 8)?;
    let limits = OfflineLimits {
        max_entries: 2,
        max_bytes: 4096,
        drop_old: true,
    };
    assert!(messages.enqueue_offline(client, &m0, None, limits)?);
    assert!(messages.enqueue_offline(client, &m1, None, limits)?);
    let entry_key = entries(&db, client)?[0].0.clone();
    db.fail_next_commit();
    assert!(messages.enqueue_offline(client, &m0, None, limits).is_err());
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 0);
    assert_eq!(entries(&db, client)?[0].0, entry_key);
    assert_eq!(entries(&db, client)?.len(), 2);

    db.fail_next_commit();
    let publish = Publish::new(m0.topic.clone(), m0.payload.clone(), QoS::AtLeastOnce)
        .packet_id(Some(PacketId(1)));
    let state = StoredOutbound {
        publish,
        phase: OutboundPhase::AwaitingPuback,
        sequence: 0,
    };
    assert!(messages.promote_offline(client, 0, Some(&state)).is_err());
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 0);
    assert!(messages.list_outbound_state(client)?.is_empty());
    assert!(messages.promote_offline(client, 0, Some(&state))?);
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 1);
    assert_eq!(messages.list_outbound_state(client)?.len(), 1);
    Ok(())
}

#[test]
fn offline_purge_rolls_back_whole_batch_on_commit_failure() -> TestResult {
    let db = store(&Faults::new())?;
    let messages = RedbMessageStore { store: db.clone() };
    let now = Instant::now();
    let limits = OfflineLimits {
        max_entries: 4,
        max_bytes: 4096,
        drop_old: false,
    };
    for client in ["purge-a", "purge-b"] {
        assert!(messages.enqueue_offline(
            client,
            &queue_message("t/e", 4)?,
            Some(now - Duration::from_secs(1)),
            limits
        )?);
    }
    db.reset_commit_count();
    db.fail_next_commit();
    assert!(messages.purge_expired_offline(now).is_err());
    assert_eq!(db.commit_count(), 0);
    for client in ["purge-a", "purge-b"] {
        assert!(messages.next_offline(client)?.is_some());
    }
    assert_eq!(messages.purge_expired_offline(now)?, 2);
    assert_eq!(db.commit_count(), 1);
    for client in ["purge-a", "purge-b"] {
        assert!(messages.next_offline(client)?.is_none());
    }
    Ok(())
}
