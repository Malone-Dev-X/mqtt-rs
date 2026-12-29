use mqtt_session::PersistRecord;

use super::store as open_store;
use super::*;
use crate::error::{BrokerError, BrokerStoreError};
use crate::store::publication::{DurableBatch, OfflineWrite, RetainedMode, RetainedOp};

fn publish(pid: u16) -> Result<Publish, Box<dyn std::error::Error>> {
    Ok(Publish::new(
        TopicName::new("batch/pub")?,
        Bytes::from_static(b"payload"),
        QoS::AtLeastOnce,
    )
    .packet_id(Some(PacketId(pid))))
}

fn offline_limits(entries: usize) -> OfflineLimits {
    OfflineLimits {
        max_entries: entries,
        max_bytes: 100_000,
        drop_old: false,
    }
}

fn offline_write(
    client_id: &str,
    payload: &'static [u8],
    limits: OfflineLimits,
) -> Result<OfflineWrite, Box<dyn std::error::Error>> {
    Ok(OfflineWrite {
        client_id: client_id.into(),
        message: Message::new(
            TopicName::new("batch/pub")?,
            Bytes::from_static(payload),
            QoS::AtLeastOnce,
        ),
        expiry_at: None,
        limits,
    })
}

fn retained_op(
    topic: &TopicName,
    payload: &'static [u8],
    mode: RetainedMode,
    limits: RetainedLimits,
) -> RetainedOp {
    RetainedOp {
        topic: topic.clone(),
        message: Some(RetainedMessage::new(
            topic.clone(),
            Bytes::from_static(payload),
            1,
        )),
        mode,
        limits,
    }
}

fn persistent_sessions(store: &RedbStore, ids: &[&str]) -> StoreResult<()> {
    let sessions = RedbSessionStore {
        store: store.clone(),
    };
    for id in ids {
        sessions.save_session(&StoredSession::new(*id, false))?;
    }
    Ok(())
}

#[test]
fn publication_batch_commits_all_tables_once_and_survives_reopen() -> TestResult {
    let faults = Faults::new();
    let store = open_store(&faults)?;
    persistent_sessions(&store, &["a", "b"])?;
    let messages = RedbMessageStore {
        store: store.clone(),
    };
    let topic = TopicName::new("batch/topic")?;
    let retained = RetainedMessage::new(topic.clone(), Bytes::from_static(b"retained"), 1);
    store.reset_commit_count();
    let mut batch = DurableBatch::new("publisher");
    batch.retains.push(RetainedOp {
        topic: topic.clone(),
        message: Some(retained.clone()),
        mode: RetainedMode::Required,
        limits: RetainedLimits::default(),
    });
    batch
        .persists
        .push(PersistRecord::Inbound(PacketId(1), publish(1)?));
    batch
        .persists
        .push(PersistRecord::Outbound(StoredOutbound::from_publish(
            publish(2)?,
        )));
    batch
        .offline
        .push(offline_write("a", b"one", offline_limits(4))?);
    batch
        .offline
        .push(offline_write("b", b"two", offline_limits(4))?);
    let outcome = store.commit_publication(batch)?;
    assert_eq!(store.commit_count(), 1);
    assert!(!outcome.retained_rejected);
    assert!(!outcome.retained_skipped);
    assert_eq!(outcome.offline_accepted, vec![true, true]);
    assert_eq!(
        RedbRetainedStore {
            store: store.clone(),
            limits: RetainedLimits::default(),
        }
        .get(&topic)?,
        Some(retained.clone())
    );
    assert_eq!(messages.list_inbound("publisher")?.len(), 1);
    assert_eq!(messages.list_outbound_state("publisher")?.len(), 1);
    assert_eq!(
        messages
            .next_offline("a")?
            .ok_or("a missing")?
            .message
            .payload,
        Bytes::from_static(b"one")
    );
    assert_eq!(
        messages
            .next_offline("b")?
            .ok_or("b missing")?
            .message
            .payload,
        Bytes::from_static(b"two")
    );
    drop(messages);
    drop(store);

    let reopened = open_store(&faults)?;
    let messages = RedbMessageStore {
        store: reopened.clone(),
    };
    assert_eq!(
        RedbRetainedStore {
            store: reopened,
            limits: RetainedLimits::default(),
        }
        .get(&topic)?,
        Some(retained)
    );
    assert_eq!(messages.list_inbound("publisher")?.len(), 1);
    assert_eq!(messages.list_outbound_state("publisher")?.len(), 1);
    assert!(messages.next_offline("a")?.is_some());
    assert!(messages.next_offline("b")?.is_some());
    Ok(())
}

#[test]
fn failed_commit_rolls_back_every_table_and_preserves_previous_commit() -> TestResult {
    let faults = Faults::new();
    let store = open_store(&faults)?;
    persistent_sessions(&store, &["a"])?;
    let topic = TopicName::new("batch/topic")?;
    let limits = RetainedLimits::default();
    let retained = RedbRetainedStore {
        store: store.clone(),
        limits,
    };
    retained.set(
        &topic,
        Some(RetainedMessage::new(
            topic.clone(),
            Bytes::from_static(b"old-retained"),
            1,
        )),
    )?;
    let messages = RedbMessageStore {
        store: store.clone(),
    };
    let offline_limit = offline_limits(4);
    assert!(messages.enqueue_offline(
        "a",
        &Message::new(
            TopicName::new("batch/old")?,
            Bytes::from_static(b"old"),
            QoS::AtLeastOnce,
        ),
        None,
        offline_limit
    )?);
    store.reset_commit_count();
    faults.disk_full();
    let mut batch = DurableBatch::new("publisher");
    batch.retains.push(retained_op(
        &topic,
        b"new-retained",
        RetainedMode::Required,
        limits,
    ));
    batch
        .persists
        .push(PersistRecord::Inbound(PacketId(1), publish(1)?));
    batch
        .offline
        .push(offline_write("a", b"new-offline", offline_limit)?);
    let result = store.commit_publication(batch);
    faults.recover();
    let error = result.err().ok_or("injected commit failure was lost")?;
    assert!(matches!(
        error,
        BrokerError::Store(BrokerStoreError::Backend(_))
    ));
    assert_eq!(store.commit_count(), 0);
    // A failed storage commit may poison the live database handle; reopen to verify persisted state.
    drop(retained);
    drop(messages);
    drop(store);

    let reopened = open_store(&faults)?;
    let messages = RedbMessageStore {
        store: reopened.clone(),
    };
    assert_eq!(
        RedbRetainedStore {
            store: reopened.clone(),
            limits: RetainedLimits::default(),
        }
        .get(&topic)?
        .ok_or("previous retained commit lost")?
        .payload,
        Bytes::from_static(b"old-retained")
    );
    assert!(messages.list_inbound("publisher")?.is_empty());
    let raw = reopened
        .read(OFFLINE, "a".into())?
        .ok_or("old offline lost")?;
    let queue = offline::decode(&raw).ok_or("corrupt offline queue")?;
    assert_eq!(queue.len(), 1);
    assert_eq!(
        queue.front().ok_or("old offline missing")?.message.payload,
        Bytes::from_static(b"old")
    );
    Ok(())
}

#[test]
fn required_retained_quota_refusal_leaves_batch_unapplied() -> TestResult {
    let faults = Faults::new();
    let store = open_store(&faults)?;
    persistent_sessions(&store, &["a"])?;
    let limits = RetainedLimits {
        max_entries: 1,
        max_bytes: 0,
    };
    let old_topic = TopicName::new("batch/old")?;
    let retained = RedbRetainedStore {
        store: store.clone(),
        limits,
    };
    retained.set(
        &old_topic,
        Some(RetainedMessage::new(
            old_topic.clone(),
            Bytes::from_static(b"old"),
            1,
        )),
    )?;
    let new_topic = TopicName::new("batch/new")?;
    let messages = RedbMessageStore {
        store: store.clone(),
    };
    store.reset_commit_count();
    let mut batch = DurableBatch::new("publisher");
    batch.retains.push(retained_op(
        &new_topic,
        b"new",
        RetainedMode::Required,
        limits,
    ));
    batch
        .persists
        .push(PersistRecord::Inbound(PacketId(1), publish(1)?));
    batch
        .offline
        .push(offline_write("a", b"queued", offline_limits(4))?);
    let outcome = store.commit_publication(batch)?;
    assert!(outcome.retained_rejected);
    assert!(outcome.offline_accepted.is_empty());
    assert_eq!(store.commit_count(), 0);
    assert!(retained.get(&new_topic)?.is_none());
    assert_eq!(
        retained
            .get(&old_topic)?
            .ok_or("old retained lost")?
            .payload,
        Bytes::from_static(b"old")
    );
    assert!(messages.list_inbound("publisher")?.is_empty());
    assert!(messages.next_offline("a")?.is_none());
    Ok(())
}

#[test]
fn optional_retained_quota_refusal_commits_other_effects() -> TestResult {
    let faults = Faults::new();
    let store = open_store(&faults)?;
    persistent_sessions(&store, &["a"])?;
    let limits = RetainedLimits {
        max_entries: 1,
        max_bytes: 0,
    };
    let old_topic = TopicName::new("batch/old")?;
    let retained = RedbRetainedStore {
        store: store.clone(),
        limits,
    };
    retained.set(
        &old_topic,
        Some(RetainedMessage::new(
            old_topic.clone(),
            Bytes::from_static(b"old"),
            1,
        )),
    )?;
    let new_topic = TopicName::new("batch/new")?;
    let messages = RedbMessageStore {
        store: store.clone(),
    };
    store.reset_commit_count();
    let mut batch = DurableBatch::new("publisher");
    batch.retains.push(retained_op(
        &new_topic,
        b"new",
        RetainedMode::Optional,
        limits,
    ));
    batch
        .persists
        .push(PersistRecord::Inbound(PacketId(1), publish(1)?));
    batch
        .offline
        .push(offline_write("a", b"queued", offline_limits(4))?);
    let outcome = store.commit_publication(batch)?;
    assert!(outcome.retained_skipped);
    assert!(!outcome.retained_rejected);
    assert_eq!(outcome.offline_accepted, vec![true]);
    assert_eq!(store.commit_count(), 1);
    assert!(retained.get(&new_topic)?.is_none());
    assert_eq!(
        retained
            .get(&old_topic)?
            .ok_or("old retained lost")?
            .payload,
        Bytes::from_static(b"old")
    );
    assert_eq!(messages.list_inbound("publisher")?.len(), 1);
    assert_eq!(
        messages
            .next_offline("a")?
            .ok_or("queued message lost")?
            .message
            .payload,
        Bytes::from_static(b"queued")
    );
    Ok(())
}

#[test]
fn check_only_retained_quota_refusal_does_not_persist_inbound() -> TestResult {
    let faults = Faults::new();
    let store = open_store(&faults)?;
    let limits = RetainedLimits {
        max_entries: 1,
        max_bytes: 0,
    };
    let old_topic = TopicName::new("batch/old")?;
    let retained = RedbRetainedStore {
        store: store.clone(),
        limits,
    };
    retained.set(
        &old_topic,
        Some(RetainedMessage::new(
            old_topic.clone(),
            Bytes::from_static(b"old"),
            1,
        )),
    )?;
    let new_topic = TopicName::new("batch/new")?;
    let messages = RedbMessageStore {
        store: store.clone(),
    };
    store.reset_commit_count();
    let mut batch = DurableBatch::new("publisher");
    batch.retains.push(retained_op(
        &new_topic,
        b"new",
        RetainedMode::CheckOnly,
        limits,
    ));
    batch
        .persists
        .push(PersistRecord::Inbound(PacketId(1), publish(1)?));
    let outcome = store.commit_publication(batch)?;
    assert!(outcome.retained_rejected);
    assert_eq!(store.commit_count(), 0);
    assert!(messages.list_inbound("publisher")?.is_empty());
    assert!(retained.get(&new_topic)?.is_none());
    Ok(())
}

#[test]
fn quota_rejected_recipient_does_not_roll_back_other_recipients() -> TestResult {
    let faults = Faults::new();
    let store = open_store(&faults)?;
    persistent_sessions(&store, &["ok", "full"])?;
    let messages = RedbMessageStore {
        store: store.clone(),
    };
    let limits = offline_limits(1);
    assert!(messages.enqueue_offline(
        "full",
        &Message::new(
            TopicName::new("batch/old")?,
            Bytes::from_static(b"old"),
            QoS::AtLeastOnce,
        ),
        None,
        limits
    )?);
    store.reset_commit_count();
    let mut batch = DurableBatch::new("publisher");
    batch.offline.push(offline_write("ok", b"new-ok", limits)?);
    batch
        .offline
        .push(offline_write("full", b"new-full", limits)?);
    let outcome = store.commit_publication(batch)?;
    assert_eq!(outcome.offline_accepted, vec![true, false]);
    assert_eq!(store.commit_count(), 1);
    assert_eq!(
        messages
            .next_offline("ok")?
            .ok_or("ok missing")?
            .message
            .payload,
        Bytes::from_static(b"new-ok")
    );
    assert_eq!(
        messages
            .next_offline("full")?
            .ok_or("full missing")?
            .message
            .payload,
        Bytes::from_static(b"old")
    );
    Ok(())
}
