use super::*;
use mqtt_proto::Message;
use mqtt_session::{OutboundPhase, StoredOutbound};

mod backend;
mod exchanges;
#[cfg(target_os = "linux")]
mod filesystem;
mod lifecycle;
mod notifications;
mod offline;
#[cfg(feature = "redb-store")]
mod publication;
mod recovery;
mod value;
use backend::{Backend, Faults};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn store(faults: &Arc<Faults>) -> StoreResult<RedbStore> {
    let db = redb::Database::builder()
        .set_cache_size(0)
        .create_with_backend(Backend(faults.clone()))
        .map_err(store_error)?;
    let store = RedbStore::from_db(Arc::new(db));
    for table in [
        SESSIONS,
        OUTBOUND,
        INBOUND,
        RETAINED,
        OFFLINE,
        OFFLINE_ENTRIES,
        WILLS,
        METADATA,
        NOTIFICATIONS,
    ] {
        store.write(table, "init".into(), None)?;
    }
    Ok(store)
}

#[test]
fn disk_full_preserves_previous_commit_after_reopen() -> TestResult {
    for table in [SESSIONS, OFFLINE, OUTBOUND, INBOUND, RETAINED, WILLS] {
        let faults = Faults::new();
        let db = store(&faults)?;
        db.write(table, "key".into(), Some(vec![1]))?;
        faults.disk_full();
        let result = db.write(table, "key".into(), Some(vec![2]));
        drop(db);
        faults.recover();
        assert!(matches!(
            result,
            Err(BrokerError::Store(BrokerStoreError::Backend(_)))
        ));
        let reopened = store(&faults)?;
        assert_eq!(reopened.read(table, "key".into())?, Some(vec![1]));
        reopened.write(table, "key".into(), Some(vec![3]))?;
        assert_eq!(reopened.read(table, "key".into())?, Some(vec![3]));
    }
    Ok(())
}

#[test]
fn backend_read_failure_is_not_reported_as_absent_session() -> TestResult {
    let faults = Faults::new();
    let store = store(&faults)?;
    let sessions = RedbSessionStore { store };
    sessions.save_session(&StoredSession::new("saved", false).principal("alice"))?;
    faults.read_failure();
    let result = sessions.load_session("saved");
    faults.recover();
    let error = result.err().ok_or("backend read failure was lost")?;
    assert!(matches!(
        error,
        BrokerError::Store(BrokerStoreError::Backend(_))
    ));
    assert!(
        std::error::Error::source(&error)
            .and_then(std::error::Error::source)
            .is_some()
    );
    Ok(())
}

#[test]
fn durable_commit_failure_reaches_the_message_store_caller() -> TestResult {
    let faults = Faults::new();
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    faults.sync_failure();
    let publish = Publish::new(
        TopicName::new("failure/out")?,
        Bytes::from_static(b"payload"),
        QoS::AtLeastOnce,
    )
    .packet_id(Some(PacketId(7)));
    let result = messages.put_outbound("saved", &publish);
    faults.recover();
    let error = result.err().ok_or("backend commit failure was lost")?;
    assert!(matches!(
        error,
        BrokerError::Store(BrokerStoreError::Backend(_))
    ));
    assert!(
        std::error::Error::source(&error)
            .and_then(std::error::Error::source)
            .is_some()
    );
    Ok(())
}

#[test]
fn corrupted_records_are_errors_in_every_store_category() -> TestResult {
    let faults = Faults::new();
    let store = store(&faults)?;
    for (table, key) in [
        (SESSIONS, "saved".to_owned()),
        (WILLS, "saved".to_owned()),
        (OFFLINE, "saved".to_owned()),
        (OUTBOUND, key_client_pid("saved", 1)),
        (INBOUND, key_client_pid("saved", 1)),
        (RETAINED, "saved/topic".to_owned()),
    ] {
        store.write(table, key, Some(vec![0xff]))?;
    }
    let sessions = RedbSessionStore {
        store: store.clone(),
    };
    let messages = RedbMessageStore {
        store: store.clone(),
    };
    let retained = RedbRetainedStore {
        store,
        limits: RetainedLimits::default(),
    };
    let errors = [
        sessions.list_wills().err().ok_or("corrupt Will accepted")?,
        sessions
            .load_session("saved")
            .err()
            .ok_or("corrupt session accepted")?,
        sessions
            .list_sessions()
            .err()
            .ok_or("corrupt session list accepted")?,
        messages
            .next_offline("saved")
            .err()
            .ok_or("corrupt offline record accepted")?,
        messages
            .list_outbound_state("saved")
            .err()
            .ok_or("corrupt outbound accepted")?,
        messages
            .list_inbound("saved")
            .err()
            .ok_or("corrupt inbound accepted")?,
        retained
            .get(&TopicName::new("saved/topic")?)
            .err()
            .ok_or("corrupt retained accepted")?,
    ];
    for error in errors {
        assert!(matches!(
            error,
            BrokerError::Store(BrokerStoreError::CorruptRecord)
        ));
    }
    Ok(())
}

#[test]
fn offline_promotion_rolls_back_on_failure_and_commits_one_owner() -> TestResult {
    let faults = Faults::new();
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    let publish = Publish::new(
        TopicName::new("saved/topic")?,
        Bytes::from_static(b"payload"),
        QoS::AtLeastOnce,
    );
    let message = Message::new(publish.topic.clone(), publish.payload.clone(), publish.qos);
    assert!(messages.enqueue_offline(
        "saved",
        &message,
        None,
        OfflineLimits {
            max_entries: 1,
            max_bytes: 100,
            drop_old: false
        }
    )?);
    let entry = messages.next_offline("saved")?.ok_or("entry missing")?;
    let mut state = StoredOutbound {
        publish,
        phase: OutboundPhase::AwaitingPuback,
        sequence: 0,
    };
    assert!(
        messages
            .promote_offline("saved", entry.sequence, Some(&state))
            .is_err()
    );
    assert!(messages.next_offline("saved")?.is_some());
    assert!(messages.list_outbound_state("saved")?.is_empty());
    state.publish.packet_id = Some(PacketId(1));
    assert!(messages.promote_offline("saved", entry.sequence, Some(&state))?);
    drop(messages);
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    assert!(messages.next_offline("saved")?.is_none());
    assert_eq!(messages.list_outbound_state("saved")?.len(), 1);
    assert!(!messages.promote_offline("saved", entry.sequence, Some(&state))?);
    Ok(())
}
