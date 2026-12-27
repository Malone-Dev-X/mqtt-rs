use super::*;

#[cfg(feature = "redb-store")]
fn stored(id: u64, client_id: &str, topic: &str) -> Result<StoredWill, Box<dyn std::error::Error>> {
    Ok(StoredWill {
        id,
        identity: Identity {
            client_id: client_id.into(),
            principal: "anonymous".into(),
            groups: Vec::new(),
        },
        message: mqtt_proto::Message::new(
            mqtt_proto::TopicName::new(topic)?,
            bytes::Bytes::from_static(b"gone"),
            mqtt_proto::QoS::AtLeastOnce,
        )
        .retain(true),
        deadline: std::time::Instant::now(),
    })
}

#[cfg(feature = "redb-store")]
#[tokio::test]
async fn durable_acl_denial_cancels_only_its_own_will() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::temp_dir().join(format!("mqtt-acl-will-{}.redb", std::process::id()));
    let acl_path = std::env::temp_dir().join(format!("mqtt-acl-will-{}.json", std::process::id()));
    std::fs::write(
        &acl_path,
        r#"{"mode":"denylist","principals":[{"principal":"anonymous","publish":["state/test"]}]}"#,
    )?;
    let shared = crate::shared_with_backend(crate::BrokerConfig {
        store_backend: crate::StoreBackend::Redb(path.clone()),
        acl_file: Some(acl_path.to_string_lossy().into_owned()),
        ..crate::BrokerConfig::default()
    })?;
    let record = stored(5, "owner", "state/test")?;
    let other = stored(9, "other-owner", "state/other")?;
    shared.sessions.save_will(&record)?;
    shared.sessions.save_will(&other)?;
    let mut receiver = crate::StoredSession::new("receiver", false).principal("anonymous");
    receiver.generation = 3;
    shared.sessions.save_session(&receiver)?;
    shared.router.subscribe_with_generation(
        mqtt_router::SubscribeEntry {
            client_id: "receiver".into(),
            filter: mqtt_proto::TopicFilter::new("state/#")?,
            options: mqtt_proto::SubscribeOptions::new(mqtt_proto::QoS::AtLeastOnce),
            shared_group: None,
        },
        3,
    );
    // A rejected publication cancels only the current owner's record and leaves no durable effect.
    commit::resolve(&shared, &record, None).await?;
    let wills = shared.sessions.list_wills()?;
    assert!(!wills.iter().any(|will| will.identity.client_id == "owner"));
    assert!(
        wills
            .iter()
            .any(|will| will.identity.client_id == "other-owner")
    );
    assert!(shared.retained.get(&record.message.topic)?.is_none());
    assert!(shared.messages.next_offline("receiver")?.is_none());
    let store = shared.recovery_db().ok_or("missing joint store")?;
    assert!(store.notification_batch(None, 128)?.is_empty());
    // The cancelled record cannot be resolved a second time.
    commit::resolve(&shared, &record, None).await?;
    drop(shared);
    std::fs::remove_file(path)?;
    std::fs::remove_file(acl_path)?;
    Ok(())
}

#[cfg(feature = "redb-store")]
#[tokio::test]
async fn uncertain_schedules_resolve_saved_and_absent_records_without_duplicate_commit()
-> Result<(), Box<dyn std::error::Error>> {
    for durable in [false, true] {
        let path = std::env::temp_dir().join(format!(
            "mqtt-uncertain-{}-{durable}.redb",
            std::process::id()
        ));
        let shared = crate::shared_with_backend(crate::BrokerConfig {
            store_backend: crate::StoreBackend::Redb(path.clone()),
            ..crate::BrokerConfig::default()
        })?;
        let record = StoredWill {
            id: 41,
            identity: Identity {
                client_id: "owner".into(),
                principal: "anonymous".into(),
                groups: Vec::new(),
            },
            message: mqtt_proto::Message::new(
                mqtt_proto::TopicName::new("state/test")?,
                bytes::Bytes::from_static(b"gone"),
                mqtt_proto::QoS::AtLeastOnce,
            )
            .retain(true),
            deadline: std::time::Instant::now(),
        };
        if durable {
            shared.sessions.save_will(&record)?;
            let mut receiver = crate::StoredSession::new("receiver", false).principal("anonymous");
            receiver.generation = 71;
            shared.sessions.save_session(&receiver)?;
            shared.router.subscribe_with_generation(
                mqtt_router::SubscribeEntry {
                    client_id: "receiver".into(),
                    filter: mqtt_proto::TopicFilter::new("state/#")?,
                    options: mqtt_proto::SubscribeOptions::new(mqtt_proto::QoS::AtLeastOnce),
                    shared_group: None,
                },
                71,
            );
        }
        schedule(
            &shared,
            record.clone(),
            time::Instant::now(),
            SaveState::Uncertain,
            None,
        );
        let mut replacement = record.clone();
        replacement.id += 1;
        shared.sessions.save_will(&replacement)?;
        assert!(resolve_pending_will(&shared, "owner", false).await.is_err());
        assert!(shared.retained.get(&record.message.topic)?.is_none());
        assert!(matches!(
            shared
                .pending_wills
                .entries
                .lock()
                .get("owner")
                .map(|entry| entry.saved),
            Some(SaveState::Uncertain)
        ));
        if durable {
            shared.sessions.save_will(&record)?;
        } else {
            shared.sessions.delete_will("owner")?;
        }
        resolve_pending_will(&shared, "owner", false).await?;
        assert!(shared.pending_wills.entries.lock().is_empty());
        assert!(shared.retained.get(&record.message.topic)?.is_some());
        if durable {
            // Recreate the pre-cleanup memory state after the durable transaction succeeded.
            let received = shared
                .sys_messages_recv
                .load(std::sync::atomic::Ordering::Relaxed);
            schedule(
                &shared,
                record.clone(),
                time::Instant::now(),
                SaveState::Durable,
                None,
            );
            resolve_pending_will(&shared, "owner", false).await?;
            assert!(shared.sessions.list_wills()?.is_empty());
            assert_eq!(
                shared
                    .sys_messages_recv
                    .load(std::sync::atomic::Ordering::Relaxed),
                received
            );
            let message = shared
                .messages
                .next_offline("receiver")?
                .ok_or("missing durable delivery")?;
            assert_eq!(
                shared
                    .recovery_db()
                    .ok_or("missing store")?
                    .notification_batch(None, 128)?
                    .len(),
                1
            );
            shared
                .messages
                .promote_offline("receiver", message.sequence, None)?;
            assert!(shared.messages.next_offline("receiver")?.is_none());
        }
        drop(shared);
        std::fs::remove_file(path)?;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn failed_id_allocation_keeps_a_volatile_timer() -> Result<(), Box<dyn std::error::Error>> {
    let shared = crate::default_shared(crate::BrokerConfig::default())?;
    let identity = Identity {
        client_id: "owner".into(),
        principal: "anonymous".into(),
        groups: Vec::new(),
    };
    let publish = mqtt_proto::Message::new(
        mqtt_proto::TopicName::new("state/test")?,
        bytes::Bytes::from_static(b"gone"),
        mqtt_proto::QoS::AtMostOnce,
    )
    .retain(true);
    assert!(
        persist_and_schedule(
            &shared,
            &identity,
            publish,
            Duration::from_secs(2),
            time::Instant::now() + Duration::from_secs(2),
            Err(BrokerError::Store("allocation failed".into())),
            shared.current_acl(),
        )
        .await
        .is_err()
    );
    assert!(shared.pending_wills.entries.lock().contains_key("owner"));
    time::advance(Duration::from_secs(3)).await;
    tokio::task::yield_now().await;
    assert!(
        shared
            .retained
            .get(&mqtt_proto::TopicName::new("state/test")?)?
            .is_some()
    );
    assert!(shared.pending_wills.entries.lock().is_empty());
    Ok(())
}
