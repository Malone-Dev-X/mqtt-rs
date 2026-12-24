use super::*;
mod crash;

#[test]
fn discarded_session_cannot_be_revived_by_a_stale_snapshot() -> TestResult {
    let faults = Faults::new();
    let db = store(&faults)?;
    let generation = db.allocate_generation()?;
    let mut session = StoredSession::new("owned", false).principal("alice");
    session.generation = generation;
    db.save_owned_session(&session, true)?;
    db.write(OFFLINE, "owned".into(), Some(vec![1]))?;
    db.write(OUTBOUND, key_client_pid("owned", 1), Some(vec![2]))?;
    db.write(INBOUND, key_client_pid("owned", 2), Some(vec![3]))?;
    db.write(WILLS, "owned".into(), Some(vec![4]))?;
    assert!(db.destroy_session("owned", generation)?);
    assert!(!db.save_owned_session(&session, false)?);
    assert!(db.read(SESSIONS, "owned".into())?.is_none());
    assert!(db.read(OFFLINE, "owned".into())?.is_none());
    assert!(db.scan(OUTBOUND, Some(&prefix_client("owned")))?.is_empty());
    assert!(db.scan(INBOUND, Some(&prefix_client("owned")))?.is_empty());
    assert_eq!(db.read(WILLS, "owned".into())?, Some(vec![4]));
    let next = db.allocate_generation()?;
    assert!(next > generation);
    session.generation = next;
    assert!(db.save_owned_session(&session, true)?);
    assert!(!db.destroy_session("owned", generation)?);
    let reopened = RedbSessionStore { store: db };
    assert_eq!(
        reopened.load_session("owned")?.ok_or("missing")?.generation,
        next
    );
    Ok(())
}

#[test]
fn session_destruction_failure_preserves_all_records() -> TestResult {
    let faults = Faults::new();
    let db = store(&faults)?;
    let mut session = StoredSession::new("owned", false).principal("alice");
    session.generation = db.allocate_generation()?;
    db.save_owned_session(&session, true)?;
    db.write(OFFLINE, "owned".into(), Some(vec![1]))?;
    db.write(OUTBOUND, key_client_pid("owned", 1), Some(vec![2]))?;
    faults.disk_full();
    assert!(db.destroy_session("owned", session.generation).is_err());
    drop(db);
    faults.recover();
    let reopened = store(&faults)?;
    assert!(reopened.read(SESSIONS, "owned".into())?.is_some());
    assert_eq!(reopened.read(OFFLINE, "owned".into())?, Some(vec![1]));
    assert_eq!(
        reopened.read(OUTBOUND, key_client_pid("owned", 1))?,
        Some(vec![2])
    );
    Ok(())
}
