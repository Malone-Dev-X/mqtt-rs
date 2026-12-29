use super::*;
use mqtt_proto::TopicFilter;
use std::cell::RefCell;
use std::time::{Duration, Instant};

thread_local! {
    static BEFORE_DELETE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
}

pub(super) fn before_delete() {
    let callback = BEFORE_DELETE.with(|slot| slot.borrow_mut().take());
    if let Some(callback) = callback {
        callback();
    }
}

#[test]
fn retained_expiry_preserves_a_replacement_committed_after_scan()
-> Result<(), Box<dyn std::error::Error>> {
    let db =
        redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
    let store = RedbStore::from_db(Arc::new(db));
    let retained = RedbRetainedStore {
        store: store.clone(),
        limits: RetainedLimits::default(),
    };
    let topic = TopicName::new("retained/replaced")?;
    let now = Instant::now();
    retained.set(
        &topic,
        Some(
            RetainedMessage::new(topic.clone(), Bytes::from_static(b"old"), 1)
                .expiry_at(Some(now - Duration::from_secs(1))),
        ),
    )?;
    let replacement_topic = topic.clone();
    let replacement_store = store.clone();
    BEFORE_DELETE.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            let writer = RedbRetainedStore {
                store: replacement_store,
                limits: RetainedLimits::default(),
            };
            assert!(
                writer
                    .set(
                        &replacement_topic,
                        Some(RetainedMessage::new(
                            replacement_topic.clone(),
                            Bytes::from_static(b"fresh"),
                            1
                        ))
                    )
                    .is_ok(),
                "replacement commit"
            );
            writer.store.reset_commit_count();
        }))
    });
    store.reset_commit_count();
    assert_eq!(retained.purge_expired_retained(now)?, 0);
    assert_eq!(store.commit_count(), 0);
    let message = retained
        .get(&topic)?
        .ok_or("fresh retained value was deleted")?;
    assert_eq!(message.payload.as_ref(), b"fresh");
    Ok(())
}

fn limited_store() -> Result<RedbRetainedStore, Box<dyn std::error::Error>> {
    let db =
        redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
    Ok(RedbRetainedStore {
        store: RedbStore::from_db(Arc::new(db)),
        limits: RetainedLimits {
            max_entries: 1,
            max_bytes: 0,
        },
    })
}

fn topic_message(
    topic: &str,
    payload: &[u8],
) -> Result<(TopicName, RetainedMessage), Box<dyn std::error::Error>> {
    let topic = TopicName::new(topic)?;
    Ok((
        topic.clone(),
        RetainedMessage::new(topic, Bytes::copy_from_slice(payload), 1),
    ))
}

#[test]
fn redb_store_charges_entries_inclusively_and_rejects_over_budget()
-> Result<(), Box<dyn std::error::Error>> {
    let retained = limited_store()?;
    let (a, first) = topic_message("a", b"x")?;
    let (b, second) = topic_message("b", b"x")?;
    retained.set(&a, Some(first.clone()))?;
    retained.set(&a, Some(first))?;
    assert_eq!(retained.matching(&TopicFilter::new("#")?)?.len(), 1);
    assert!(matches!(
        retained.set(&b, Some(second)),
        Err(crate::error::BrokerError::RetainedQuota)
    ));
    assert!(retained.get(&b)?.is_none());
    Ok(())
}

#[test]
fn redb_store_keeps_unmodified_retained_value_on_quota_rejection()
-> Result<(), Box<dyn std::error::Error>> {
    let db =
        redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
    let retained = RedbRetainedStore {
        store: RedbStore::from_db(Arc::new(db)),
        limits: RetainedLimits {
            max_entries: 0,
            max_bytes: 106,
        },
    };
    let (topic, original) = topic_message("sensor/state", b"12345")?;
    retained.set(&topic, Some(original))?;
    let old = retained.get(&topic)?.ok_or("missing old value")?;
    let oversized = RetainedMessage::new(topic.clone(), Bytes::from(vec![b'n'; 95]), 1);
    assert!(matches!(
        retained.set(&topic, Some(oversized)),
        Err(crate::error::BrokerError::RetainedQuota)
    ));
    let after = retained.get(&topic)?.ok_or("old value torn down")?;
    assert_eq!(after.charged_bytes(), old.charged_bytes());
    assert_eq!(after.payload, old.payload);
    // can_set agrees with set on the read transaction (same replacement_fits billing).
    let exact = RetainedMessage::new(topic.clone(), Bytes::from(vec![b'n'; 94]), 1);
    assert!(retained.can_set(&topic, &exact)?);
    let over = RetainedMessage::new(topic.clone(), Bytes::from(vec![b'n'; 95]), 1);
    assert!(!retained.can_set(&topic, &over)?);
    retained.set(&topic, Some(exact))?;
    assert_eq!(
        retained
            .get(&topic)?
            .ok_or("replacement not stored")?
            .charged_bytes(),
        106
    );
    retained.set(&topic, None)?;
    assert!(retained.get(&topic)?.is_none());
    Ok(())
}

#[test]
fn redb_store_reopen_keeps_preexisting_over_budget_data_without_deletion()
-> Result<(), Box<dyn std::error::Error>> {
    // The over-limit state is created with the default (unlimited) limits, then the store is
    // reopened with a tighter budget: reopening must not delete pre-existing data.
    let db =
        redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
    let db = Arc::new(db);
    {
        let unlimited = RedbRetainedStore {
            store: RedbStore::from_db(db.clone()),
            limits: RetainedLimits::default(),
        };
        let (a, message_a) = topic_message("a", b"x")?;
        let (b, message_b) = topic_message("b", b"y")?;
        unlimited.set(&a, Some(message_a))?;
        unlimited.set(&b, Some(message_b))?;
    }
    let tight = RedbRetainedStore {
        store: RedbStore::from_db(db),
        limits: RetainedLimits {
            max_entries: 1,
            max_bytes: 0,
        },
    };
    assert_eq!(tight.matching(&TopicFilter::new("#")?)?.len(), 2);
    let (c, message_c) = topic_message("c", b"z")?;
    assert!(matches!(
        tight.set(&c, Some(message_c)),
        Err(crate::error::BrokerError::RetainedQuota)
    ));
    assert!(tight.get(&c)?.is_none());
    assert_eq!(tight.matching(&TopicFilter::new("#")?)?.len(), 2);
    Ok(())
}
mod accounting;
mod matching;
mod perf;
