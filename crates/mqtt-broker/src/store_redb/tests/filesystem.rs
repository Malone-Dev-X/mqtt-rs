use super::*;
use std::process::Command;

// Each table gets a fresh private mount. A failed mount must stop before any writes.
#[test]
#[ignore = "requires Linux user and mount namespaces and tmpfs"]
fn filesystem_full_preserves_commits() -> TestResult {
    let namespace = std::fs::read_link("/proc/self/ns/mnt")?;
    if let Some(parent) = std::env::var_os("MQTT_PRIVATE_REDB_TEST") {
        assert_ne!(namespace.as_os_str(), parent);
    } else {
        let dir = std::env::temp_dir().join(format!("mqtt-redb-full-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        let result = Command::new("unshare")
            .args([
                "--user",
                "--map-root-user",
                "--mount",
                "--propagation",
                "private",
            ])
            .arg(std::env::current_exe()?)
            .args([
                "--ignored",
                "--exact",
                "store_redb::tests::filesystem::filesystem_full_preserves_commits",
                "--nocapture",
            ])
            .env("MQTT_PRIVATE_REDB_TEST", namespace)
            .env("TMPDIR", &dir)
            .output();
        std::fs::remove_dir(dir)?;
        let result = result?;
        assert!(result.status.success(), "{result:?}");
        assert!(String::from_utf8(result.stdout)?.contains("1 passed"));
        return Ok(());
    }
    let dir = std::env::temp_dir();
    let path = dir.join("broker.redb");
    let reserve = dir.join("reserve");
    for table in [
        SESSIONS,
        OUTBOUND,
        INBOUND,
        RETAINED,
        OFFLINE,
        OFFLINE_ENTRIES,
        WILLS,
    ] {
        assert!(
            Command::new("mount")
                .args(["-t", "tmpfs", "-o", "size=4m", "tmpfs"])
                .arg(&dir)
                .status()?
                .success()
        );
        let db = RedbStore::open(&path)?;
        db.write(table, "key".into(), Some(vec![1]))?;
        std::fs::write(&reserve, vec![0; 1024 * 1024])?;
        let error = db
            .write(table, "key".into(), Some(vec![2; 8 * 1024 * 1024]))
            .err()
            .ok_or("oversized commit succeeded")?;
        let BrokerError::Store(BrokerStoreError::Backend(source)) = &error else {
            return Err(error.into());
        };
        assert!(
            matches!(source.downcast_ref::<redb::CommitError>(),
            Some(redb::CommitError::Storage(redb::StorageError::Io(io))) if io.raw_os_error() == Some(28)),
            "{error:?}"
        );
        drop(db);
        std::fs::remove_file(&reserve)?;
        let reopened = RedbStore::open(&path)?;
        assert_eq!(reopened.read(table, "key".into())?, Some(vec![1]));
        reopened.write(table, "key".into(), Some(vec![3]))?;
        drop(reopened);
        assert_eq!(
            RedbStore::open(&path)?.read(table, "key".into())?,
            Some(vec![3])
        );
    }
    Ok(())
}
