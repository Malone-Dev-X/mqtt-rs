use super::*;
use crate::store_redb::offline::encode_legacy;

fn exchange(message: &Message, pid: u16, sequence: u64) -> StoredOutbound {
    StoredOutbound {
        publish: Publish::new(
            message.topic.clone(),
            message.payload.clone(),
            QoS::AtLeastOnce,
        )
        .packet_id(Some(PacketId(pid))),
        phase: OutboundPhase::AwaitingPuback,
        sequence,
    }
}

#[test]
fn batch_promotion_commits_entries_and_outbound_once() -> TestResult {
    let faults = Faults::new();
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    let client = "batch-store";
    let limits = OfflineLimits {
        max_entries: 4,
        max_bytes: 4096,
        drop_old: false,
    };
    let queued = [
        queue_message("t/a", 4)?,
        queue_message("t/b", 5)?,
        queue_message("t/c", 6)?,
    ];
    for message in &queued {
        assert!(messages.enqueue_offline(client, message, None, limits)?);
    }
    messages.store.reset_commit_count();
    let batch = messages.store.peek_offline_batch(client, 2)?;
    assert_eq!(
        batch.iter().map(|entry| entry.sequence).collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert!(messages.store.peek_offline_batch(client, 0)?.is_empty());
    let first = exchange(&queued[0], 1, 0);
    assert!(
        messages
            .store
            .promote_offline_batch(client, &[(0, Some(first)), (1, None)])?
    );
    assert_eq!(messages.store.commit_count(), 1);
    let outbound = messages.list_outbound_state(client)?;
    assert_eq!(outbound.len(), 1);
    assert_eq!(outbound[0].publish.packet_id, Some(PacketId(1)));
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 2);
    assert_eq!(entries(&messages.store, client)?.len(), 1);

    assert!(!messages.store.promote_offline_batch(client, &[(1, None)])?);
    assert_eq!(messages.store.commit_count(), 1);
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 2);

    let last = exchange(&queued[2], 3, 2);
    messages.store.fail_next_commit();
    assert!(
        messages
            .store
            .promote_offline_batch(client, &[(2, Some(last))])
            .is_err()
    );
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 2);
    assert_eq!(messages.list_outbound_state(client)?.len(), 1);
    let last = exchange(&queued[2], 3, 2);
    assert!(
        messages
            .store
            .promote_offline_batch(client, &[(2, Some(last))])
            .is_ok()
    );
    assert!(messages.next_offline(client)?.is_none());
    assert!(entries(&messages.store, client)?.is_empty());
    assert!(messages.store.read(OFFLINE, client.into())?.is_none());
    assert_eq!(messages.list_outbound_state(client)?.len(), 2);
    Ok(())
}

#[test]
fn legacy_batch_promotion_validates_front_and_migrates_remainder() -> TestResult {
    let faults = Faults::new();
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    let client = "batch-legacy";
    let limits = OfflineLimits {
        max_entries: 4,
        max_bytes: 4096,
        drop_old: false,
    };
    let queued = [
        queue_message("t/a", 4)?,
        queue_message("t/b", 5)?,
        queue_message("t/c", 6)?,
    ];
    let mut legacy = OfflineQueue::default();
    for message in &queued {
        assert!(legacy.push(message, None, limits));
    }
    let encoded = encode_legacy(&legacy);
    messages
        .store
        .write(OFFLINE, client.into(), Some(encoded.clone()))?;
    let batch = messages.store.peek_offline_batch(client, 2)?;
    assert_eq!(
        batch.iter().map(|entry| entry.sequence).collect::<Vec<_>>(),
        vec![0, 1]
    );
    messages.store.reset_commit_count();
    assert!(!messages.store.promote_offline_batch(client, &[(1, None)])?);
    assert_eq!(messages.store.commit_count(), 0);
    assert_eq!(messages.store.read(OFFLINE, client.into())?, Some(encoded));

    let first = exchange(&queued[0], 1, 0);
    assert!(
        messages
            .store
            .promote_offline_batch(client, &[(0, Some(first)), (1, None)])?
    );
    assert_eq!(messages.store.commit_count(), 1);
    let front = messages.next_offline(client)?.ok_or("missing")?;
    assert_eq!(front.sequence, 2);
    assert_eq!(front.message.payload, queued[2].payload);
    assert_eq!(messages.list_outbound_state(client)?.len(), 1);
    assert_eq!(
        messages
            .store
            .read(OFFLINE, client.into())?
            .ok_or("missing metadata")?
            .len(),
        29
    );
    assert!(messages.store.promote_offline_batch(client, &[(2, None)])?);
    assert!(messages.next_offline(client)?.is_none());
    assert!(entries(&messages.store, client)?.is_empty());
    assert!(messages.store.read(OFFLINE, client.into())?.is_none());
    Ok(())
}
