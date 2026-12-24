use super::*;
use crate::store_redb::notifications::{Notification, NotificationKind, NotificationLimits};
use std::process::Command;

#[test]
fn process_exit_preserves_destroy_and_claim_boundaries() -> TestResult {
    const PATH: &str = "MQTT_TEST_DESTROY_DB";
    const STEP: &str = "MQTT_TEST_DESTROY_STEP";
    if let Some(path) = std::env::var_os(PATH) {
        let db = RedbStore::open(Path::new(&path))?;
        match std::env::var(STEP)?.as_str() {
            "before" => {
                let tx = db.db.begin_write()?;
                assert!(RedbStore::stage_destroy(&tx, "owned", 7)?);
                std::process::exit(41);
            }
            "after" => assert!(db.destroy_session("owned", 7)?),
            "claim" => {
                let rows = db.notification_batch(None, 128)?;
                assert!(db.claim_live(&rows[0].0)?.is_some());
            }
            _ => return Err("unknown crash boundary".into()),
        }
        std::process::exit(42);
    }
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let path = std::env::temp_dir().join(format!("destroy-{}-{unique}.redb", std::process::id()));
    let db = RedbStore::open(&path)?;
    let mut session = StoredSession::new("owned", false).principal("alice");
    session.generation = 7;
    db.save_owned_session(&session, true)?;
    db.write(OFFLINE, "owned".into(), Some(vec![1]))?;
    db.write(OUTBOUND, key_client_pid("owned", 1), Some(vec![2]))?;
    db.write(INBOUND, key_client_pid("owned", 2), Some(vec![3]))?;
    db.write(WILLS, "owned".into(), Some(vec![4]))?;
    let limits = NotificationLimits {
        max_entries: 2,
        max_bytes: 4096,
        drop_old: false,
    };
    let durable = Notification {
        client_id: "owned".into(),
        principal: "alice".into(),
        generation: 7,
        version: 8,
        kind: NotificationKind::Durable,
    };
    assert!(db.put_notification(&durable, limits)?);
    let live = Notification {
        client_id: "peer".into(),
        version: 9,
        kind: NotificationKind::Live {
            boot: 1,
            instance: 1,
            message: Message::new(TopicName::new("state/test")?, Bytes::new(), QoS::AtMostOnce),
            expiry: None,
        },
        ..durable
    };
    assert!(db.put_notification(&live, limits)?);
    drop(db);
    for (step, code, count) in [("before", 41, 2), ("after", 42, 1), ("claim", 42, 0)] {
        let output = Command::new(std::env::current_exe()?)
            .arg("process_exit_preserves_destroy_and_claim_boundaries")
            .env(PATH, &path)
            .env(STEP, step)
            .output()?;
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        let db = RedbStore::open(&path)?;
        for (table, key) in [
            (SESSIONS, "owned".into()),
            (OFFLINE, "owned".into()),
            (OUTBOUND, key_client_pid("owned", 1)),
            (INBOUND, key_client_pid("owned", 2)),
        ] {
            assert_eq!(db.read(table, key)?.is_some(), step == "before");
        }
        assert_eq!(db.read(WILLS, "owned".into())?, Some(vec![4]));
        assert_eq!(db.notification_batch(None, 128)?.len(), count);
        if step == "claim" {
            assert!(db.claim_live(&live.key())?.is_none());
            assert_eq!(
                db.read(METADATA, "notifications_usage".into())?,
                Some(vec![0; 16])
            );
        }
    }
    std::fs::remove_file(path)?;
    Ok(())
}
