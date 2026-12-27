use super::*;
use std::process::Command;

#[test]
fn will_commit_survives_process_exit() -> TestResult {
    const PATH: &str = "MQTT_TEST_WILL_CRASH_DB";
    let topic = TopicName::new("state/will")?;
    let record = crate::StoredWill {
        id: 1,
        identity: crate::Identity {
            client_id: "owner".into(),
            principal: "alice".into(),
            groups: Vec::new(),
        },
        message: Message::new(topic.clone(), Bytes::from_static(b"gone"), QoS::AtLeastOnce)
            .retain(true),
        deadline: std::time::Instant::now(),
    };
    if let Some(path) = std::env::var_os(PATH) {
        let db = RedbStore::open(Path::new(&path))?;
        let publish = Publish::new(topic, record.message.payload.clone(), record.message.qos);
        let deliveries = ["a", "b"].map(|id| {
            RoutedPublish::from_publish(
                &publish,
                id,
                SubscribeOptions::new(QoS::AtLeastOnce),
                Vec::new(),
            )
        });
        let limits = OfflineLimits {
            max_entries: 4,
            max_bytes: 4096,
            drop_old: false,
        };
        // Exit without running transaction or database destructors on either side of commit.
        if std::env::var_os("MQTT_TEST_WILL_COMMIT").is_none() {
            let txn = db.db.begin_write()?;
            assert_eq!(
                RedbStore::stage_will(&txn, &record, &deliveries, None, limits)?,
                2
            );
            std::process::exit(41);
        }
        assert_eq!(db.recover_will(&record, &deliveries, None, limits)?, 2);
        std::process::exit(42);
    }
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("will-crash-{}-{unique}.redb", std::process::id()));
    open_redb_stores(&path)?.0.save_will(&record)?;
    for committed in [false, true] {
        let mut child = Command::new(std::env::current_exe()?);
        child
            .arg("will_commit_survives_process_exit")
            .env(PATH, &path)
            .env_remove("MQTT_TEST_WILL_COMMIT");
        if committed {
            child.env("MQTT_TEST_WILL_COMMIT", "1");
        }
        let output = child.output()?;
        assert_eq!(
            output.status.code(),
            Some(if committed { 42 } else { 41 }),
            "{output:?}"
        );
        let (sessions, messages, retained) = open_redb_stores(&path)?;
        assert_eq!(sessions.list_wills()?.len(), usize::from(!committed));
        assert_eq!(retained.get(&topic)?.is_some(), committed);
        for id in ["a", "b"] {
            let entry = messages.next_offline(id)?;
            assert_eq!(entry.is_some(), committed);
            if let Some(entry) = entry {
                assert_eq!(entry.message.payload, record.message.payload);
                assert!(messages.promote_offline(id, entry.sequence, None)?);
                assert!(messages.next_offline(id)?.is_none());
            }
        }
    }
    std::fs::remove_file(path)?;
    Ok(())
}
