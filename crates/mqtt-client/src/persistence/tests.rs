#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::{TopicFilter, TopicName};

const HELPER_MODE: &str = "MQTT_CLIENT_PERSISTENCE_TEST_MODE";
const HELPER_PATH: &str = "MQTT_CLIENT_PERSISTENCE_TEST_PATH";
const HELPER_READY: &str = "MQTT_CLIENT_PERSISTENCE_TEST_READY";
const HELPER_STOP: &str = "MQTT_CLIENT_PERSISTENCE_TEST_STOP";
const HELPER_TEST: &str = "persistence::tests::persistence_process_helper";

fn spawn_helper(
    mode: &str,
    path: &std::path::Path,
    extra: &[(&str, &std::path::Path)],
) -> io::Result<std::process::Child> {
    let mut command = std::process::Command::new(std::env::current_exe()?);
    command
        .args(["--exact", HELPER_TEST, "--nocapture"])
        .env(HELPER_MODE, mode)
        .env(HELPER_PATH, path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
    for (key, value) in extra {
        command.env(key, value);
    }
    command.spawn()
}

fn temp_files(dir: &std::path::Path, state_name: &str) -> io::Result<Vec<PathBuf>> {
    let prefix = format!("{state_name}.tmp-");
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(&prefix))
        {
            files.push(entry.path());
        }
    }
    files.sort();
    Ok(files)
}

#[test]
fn persistence_process_helper() {
    let Ok(mode) = std::env::var(HELPER_MODE) else {
        return;
    };
    let path = PathBuf::from(std::env::var(HELPER_PATH).unwrap());
    let cfg = config(Some(path.clone()));
    let mut store = Persistence::open(Some(path), &cfg).unwrap();
    match mode.as_str() {
        "hold_lock" => {
            let ready = PathBuf::from(std::env::var(HELPER_READY).unwrap());
            let stop = PathBuf::from(std::env::var(HELPER_STOP).unwrap());
            fs::write(&ready, b"ready").unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !stop.exists() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            assert!(
                stop.exists(),
                "lock helper timed out waiting for stop signal"
            );
            drop(store);
        }
        "crash_before_sync" => {
            set_test_abort_point(Some(TestAbortPoint::BeforeSync));
            store.push_offline(&message(b"after")).unwrap();
        }
        "crash_before_rename" => {
            set_test_abort_point(Some(TestAbortPoint::BeforeRename));
            store.push_offline(&message(b"after")).unwrap();
        }
        "crash_after_rename" => {
            set_test_abort_point(Some(TestAbortPoint::AfterRename));
            store.push_offline(&message(b"after")).unwrap();
        }
        other => {
            eprintln!("unknown helper mode {other}");
            std::process::exit(2);
        }
    }
}

fn config(path: Option<PathBuf>) -> ClientConfig {
    let mut cfg = ClientConfig::new("mqtt://127.0.0.1:1883", "persist-unit");
    cfg.protocol_version = mqtt_proto::ProtocolVersion::V5;
    cfg.persistence_path = path;
    cfg
}

fn message(payload: &'static [u8]) -> Message {
    Message::new(
        TopicName::new("t/x").unwrap(),
        Bytes::from_static(payload),
        QoS::AtLeastOnce,
    )
}

#[test]
fn open_enforces_exclusive_use_and_releases_on_drop() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("client.dat");
    let cfg = config(Some(path.clone()));
    let first = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    let err =
        Persistence::open(cfg.persistence_path.clone(), &cfg).expect_err("second open must fail");
    assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
    assert!(Persistence::is_busy(&path));
    drop(first);
    assert!(!Persistence::is_busy(&path));
    let reopened = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    assert!(reopened.is_enabled());
    Ok(())
}

#[test]
fn open_enforces_exclusive_lock_across_processes() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("client.dat");
    let ready = dir.path().join("ready");
    let stop = dir.path().join("stop");
    let cfg = config(Some(path.clone()));
    let mut child = spawn_helper(
        "hold_lock",
        &path,
        &[(HELPER_READY, &ready), (HELPER_STOP, &stop)],
    )?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !ready.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "lock helper did not become ready"
        );
        assert!(child.try_wait()?.is_none(), "lock helper exited early");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let err = Persistence::open(Some(path.clone()), &cfg)
        .expect_err("second process must not acquire the same persistence path");
    assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
    fs::write(&stop, b"stop")?;
    let output = child.wait_with_output()?;
    assert!(
        output.status.success(),
        "lock helper failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reopened = Persistence::open(Some(path), &cfg)?;
    assert!(reopened.is_enabled());
    Ok(())
}

#[test]
fn process_crash_at_write_stages_preserves_atomic_state_and_releases_lock() -> io::Result<()> {
    for (mode, expected) in [
        ("crash_before_sync", vec![b"before".to_vec()]),
        ("crash_before_rename", vec![b"before".to_vec()]),
        (
            "crash_after_rename",
            vec![b"before".to_vec(), b"after".to_vec()],
        ),
    ] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("client.dat");
        let cfg = config(Some(path.clone()));
        {
            let mut store = Persistence::open(Some(path.clone()), &cfg)?;
            store.push_offline(&message(b"before"))?;
        }
        let output = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", HELPER_TEST, "--nocapture"])
            .env(HELPER_MODE, mode)
            .env(HELPER_PATH, &path)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .output()?;
        assert!(
            !output.status.success(),
            "{mode} helper must abort the process: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let state_name = path.file_name().and_then(|name| name.to_str()).unwrap();
        let stale_before = temp_files(dir.path(), state_name)?;
        if mode != "crash_after_rename" {
            assert!(
                !stale_before.is_empty(),
                "{mode} must leave the uncommitted temp file before reopen"
            );
        } else {
            assert!(
                stale_before.is_empty(),
                "committed rename must not leave a temp file"
            );
        }
        let reopened = Persistence::open(Some(path.clone()), &cfg)?;
        let payloads: Vec<Vec<u8>> = reopened
            .offline_messages()
            .into_iter()
            .map(|message| message.payload.to_vec())
            .collect();
        assert_eq!(payloads, expected, "state mismatch for {mode}");
        assert!(
            temp_files(dir.path(), state_name)?.is_empty(),
            "reopen must clean stale temp files for {mode}"
        );
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        assert!(
            PathBuf::from(lock_path).exists(),
            "sibling lock file must persist for {mode}"
        );
    }
    Ok(())
}

#[test]
fn assigned_client_id_round_trips_and_rolls_back_on_save_failure() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("client.dat");
    let mut cfg = config(Some(path.clone()));
    cfg.client_id.clear();
    let mut store = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    assert_eq!(store.assigned_client_id(), None);
    store.set_assigned_client_id("assigned-id")?;
    drop(store);
    let mut reopened = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    assert_eq!(
        reopened.assigned_client_id().as_deref(),
        Some("assigned-id")
    );
    reopened.clear_all()?;
    assert_eq!(reopened.assigned_client_id(), None);
    drop(reopened);
    let reopened = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    assert_eq!(reopened.assigned_client_id(), None);
    drop(reopened);

    let mut store = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    store.set_assigned_client_id("first")?;
    fs::remove_file(&path)?;
    fs::create_dir(&path)?;
    assert!(store.set_assigned_client_id("second").is_err());
    assert_eq!(store.assigned_client_id().as_deref(), Some("first"));
    assert!(store.clear_all().is_err());
    assert_eq!(store.assigned_client_id().as_deref(), Some("first"));
    Ok(())
}

#[test]
fn legacy_v2_store_loads_without_assigned_id_and_migrates() -> io::Result<()> {
    use super::format::{HEADER_LEN, IDENTITY_LEN, MAGIC, fnv1a};

    let dir = tempfile::tempdir()?;
    let path = dir.path().join("client.dat");
    let cfg = config(Some(path.clone()));
    let mut store = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    store.push_offline(&message(b"legacy"))?;
    drop(store);
    let bytes = fs::read(&path)?;
    assert_eq!(&bytes[..MAGIC.len()], MAGIC);
    let payload = &bytes[HEADER_LEN..];
    assert_eq!(payload.first(), Some(&0), "v3 None tag must start payload");
    let legacy_payload = &payload[1..];
    let mut legacy = Vec::new();
    legacy.extend_from_slice(b"MQTTCS02");
    legacy.extend_from_slice(&bytes[MAGIC.len()..MAGIC.len() + IDENTITY_LEN]);
    legacy.extend_from_slice(&fnv1a(legacy_payload).to_le_bytes());
    legacy.extend_from_slice(legacy_payload);
    fs::write(&path, &legacy)?;

    let migrated = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    assert_eq!(migrated.assigned_client_id(), None);
    assert_eq!(migrated.offline_messages().len(), 1);
    let rewritten = fs::read(&path)?;
    assert_eq!(&rewritten[..MAGIC.len()], MAGIC);
    Ok(())
}

#[test]
fn open_rejects_foreign_identity_and_corruption_without_rewriting() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("client.dat");
    let cfg = config(Some(path.clone()));
    let mut store = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    store.push_offline(&message(b"saved"))?;
    drop(store);
    let original = fs::read(&path)?;

    let mut alien = cfg.clone();
    alien.client_id = "other".into();
    let err = Persistence::open(alien.persistence_path.clone(), &alien)
        .expect_err("foreign identity must fail");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path)?, original);

    fs::write(&path, b"corrupt")?;
    let err =
        Persistence::open(cfg.persistence_path.clone(), &cfg).expect_err("corrupt file must fail");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path)?, b"corrupt");
    Ok(())
}

#[test]
fn state_round_trips_and_records_roll_back_on_save_failure() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("client.dat");
    let cfg = config(Some(path.clone()));
    let mut store = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    store.set_subscription(
        TopicFilter::new("saved/#").unwrap(),
        SubscribeOptions::new(QoS::AtLeastOnce)
            .no_local()
            .subscription_id(42),
    )?;
    store.push_offline(&message(b"offline"))?;
    let publish = Publish::new(
        TopicName::new("t/x").unwrap(),
        Bytes::from_static(b"outbound"),
        QoS::AtLeastOnce,
    )
    .packet_id(Some(PacketId(7)));
    store.apply_record(&PersistRecord::Outbound(StoredOutbound {
        publish,
        phase: OutboundPhase::AwaitingPuback,
        sequence: 3,
    }))?;
    let inbound = Publish::new(
        TopicName::new("t/in").unwrap(),
        Bytes::from_static(b"inbound"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(9)));
    store.apply_record(&PersistRecord::Inbound(PacketId(9), inbound))?;
    drop(store);

    let cfg2 = config(Some(path.clone()));
    let mut loaded = Persistence::open(cfg2.persistence_path.clone(), &cfg2)?;
    assert_eq!(loaded.subscriptions().len(), 1);
    assert_eq!(loaded.offline_messages().len(), 1);
    assert_eq!(loaded.outbound().len(), 1);
    assert_eq!(loaded.outbound()[0].publish.packet_id, Some(PacketId(7)));
    assert_eq!(loaded.inbound().len(), 1);
    loaded.apply_record(&PersistRecord::ClearOutbound(PacketId(7)))?;
    loaded.apply_record(&PersistRecord::ClearInbound(PacketId(9)))?;
    assert!(loaded.outbound().is_empty());
    assert!(loaded.inbound().is_empty());

    // Replace the backing path with a directory so the next atomic rename fails.
    fs::remove_file(&path)?;
    fs::create_dir(&path)?;
    let before = loaded.offline_messages();
    assert!(loaded.push_offline(&message(b"cannot-save")).is_err());
    assert_eq!(loaded.offline_messages(), before);
    Ok(())
}

#[test]
fn missing_session_requeues_outbound_before_existing_offline_and_clears_inbound() -> io::Result<()>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("client.dat");
    let cfg = config(Some(path));
    let mut store = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    store.push_offline(&message(b"existing"))?;
    let outbound = |payload: &'static [u8], pid: u16, sequence: u64| StoredOutbound {
        publish: Publish::new(
            TopicName::new("t/x").unwrap(),
            Bytes::from_static(payload),
            QoS::AtLeastOnce,
        )
        .packet_id(Some(PacketId(pid))),
        phase: OutboundPhase::AwaitingPuback,
        sequence,
    };
    store.apply_record(&PersistRecord::Outbound(outbound(b"second", 7, 9)))?;
    store.apply_record(&PersistRecord::Outbound(outbound(b"first", 2, 3)))?;
    let inbound = Publish::new(
        TopicName::new("t/in").unwrap(),
        Bytes::from_static(b"in"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(9)));
    store.apply_record(&PersistRecord::Inbound(PacketId(9), inbound))?;

    store.requeue_session_exchanges()?;
    assert!(store.outbound().is_empty());
    assert!(store.inbound().is_empty());
    let payloads: Vec<_> = store
        .offline_messages()
        .into_iter()
        .map(|message| message.payload.to_vec())
        .collect();
    assert_eq!(
        payloads,
        [b"first".to_vec(), b"second".to_vec(), b"existing".to_vec()]
    );

    drop(store);
    let reopened = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    assert!(reopened.outbound().is_empty());
    assert!(reopened.inbound().is_empty());
    assert_eq!(reopened.offline_messages().len(), 3);
    Ok(())
}

#[test]
fn requeue_session_exchanges_rolls_back_on_save_failure() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("client.dat");
    let cfg = config(Some(path.clone()));
    let mut store = Persistence::open(cfg.persistence_path.clone(), &cfg)?;
    store.push_offline(&message(b"existing"))?;
    let publish = Publish::new(
        TopicName::new("t/x").unwrap(),
        Bytes::from_static(b"outbound"),
        QoS::AtLeastOnce,
    )
    .packet_id(Some(PacketId(7)));
    store.apply_record(&PersistRecord::Outbound(StoredOutbound {
        publish: publish.clone(),
        phase: OutboundPhase::AwaitingPuback,
        sequence: 1,
    }))?;
    store.apply_record(&PersistRecord::Inbound(PacketId(7), publish))?;

    fs::remove_file(&path)?;
    fs::create_dir(&path)?;
    assert!(store.requeue_session_exchanges().is_err());
    assert_eq!(store.outbound().len(), 1);
    assert_eq!(store.inbound().len(), 1);
    let offline = store.offline_messages();
    assert_eq!(offline.len(), 1);
    assert_eq!(offline[0].payload.as_ref(), b"existing");
    Ok(())
}
