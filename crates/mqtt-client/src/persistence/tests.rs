#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::{TopicFilter, TopicName};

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
