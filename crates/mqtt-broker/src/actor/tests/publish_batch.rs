use super::*;
use crate::broker_shared::shared_with_backend;
use crate::config::{OverflowPolicy, StoreBackend};
use crate::error::BrokerError;
use crate::store::OfflineLimits;
use futures::{SinkExt, StreamExt};
use mqtt_codec::MqttCodec;
use mqtt_proto::packet::{Puback, Publish, Pubrel, SubRequest, Subscribe, SubscribeOptions};
use mqtt_proto::{Message, PacketId, Property, TopicFilter, TopicName};
use mqtt_router::SubscribeEntry;
use tokio::time::timeout;
use tokio_util::codec::Framed;

type TestResult = Result<(), Box<dyn std::error::Error>>;
type Task = tokio::task::JoinHandle<Result<(), BrokerError>>;

fn temp_path(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "mqtt-publish-batch-{label}-{}-{}.redb",
        std::process::id(),
        rand::random::<u64>()
    ))
}

fn redb_shared(
    path: &std::path::Path,
    configure: impl FnOnce(&mut BrokerConfig),
) -> Result<Arc<BrokerShared>, Box<dyn std::error::Error>> {
    let mut config = BrokerConfig {
        store_backend: StoreBackend::Redb(path.to_path_buf()),
        ..BrokerConfig::default()
    };
    configure(&mut config);
    Ok(shared_with_backend(config)?)
}

fn add_offline_subscriber(shared: &BrokerShared, client_id: &str, filter: &str) -> TestResult {
    shared
        .sessions
        .save_session(&StoredSession::new(client_id, false).principal("anonymous"))?;
    shared.router.subscribe(SubscribeEntry {
        client_id: client_id.into(),
        filter: TopicFilter::new(filter)?,
        options: SubscribeOptions::new(QoS::AtLeastOnce),
        shared_group: None,
    });
    Ok(())
}

fn publish(
    topic: &str,
    payload: &'static [u8],
    qos: QoS,
    pid: u16,
    retain: bool,
) -> Result<Publish, Box<dyn std::error::Error>> {
    Ok(
        Publish::new(TopicName::new(topic)?, Bytes::from_static(payload), qos)
            .packet_id(Some(PacketId(pid)))
            .retain(retain),
    )
}

async fn open_checked(
    shared: &Arc<BrokerShared>,
    connect: Connect,
) -> Result<(Framed<tokio::io::DuplexStream, MqttCodec>, Task), Box<dyn std::error::Error>> {
    let (server, client) = tokio::io::duplex(4096);
    let shared = shared.clone();
    let task = tokio::spawn(async move {
        run_connection(
            Box::new(super::will_lifecycle::stream::TestStream(server)),
            "test".into(),
            shared,
        )
        .await
    });
    let mut peer = Framed::new(
        client,
        MqttCodec::with_default_limit(connect.protocol_version),
    );
    peer.send(Packet::Connect(connect)).await?;
    match timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before CONNACK")??
    {
        Packet::Connack(ack) if ack.reason == ReasonCode::Success => Ok((peer, task)),
        other => Err(format!("expected successful CONNACK, received {other:?}").into()),
    }
}

async fn release(shared: Arc<BrokerShared>, path: &std::path::Path) {
    shared.request_shutdown();
    drop(shared);
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn qos0_retained_publish_commits_retention_once_without_offline_qos0() -> TestResult {
    let path = temp_path("qos0");
    let shared = redb_shared(&path, |_| {})?;
    add_offline_subscriber(&shared, "sub-a", "batch/#")?;
    add_offline_subscriber(&shared, "sub-b", "batch/#")?;
    let (mut peer, task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let store = shared.recovery_db().ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    let topic = TopicName::new("batch/qos0")?;
    peer.send(Packet::Publish(
        Publish::new(
            topic.clone(),
            Bytes::from_static(b"payload"),
            QoS::AtMostOnce,
        )
        .retain(true),
    ))
    .await?;
    peer.send(Packet::Pingreq).await?;
    assert!(matches!(
        timeout(Duration::from_secs(2), peer.next())
            .await?
            .ok_or("closed")??,
        Packet::Pingresp
    ));
    assert_eq!(store.commit_count(), 1);
    assert_eq!(
        shared
            .retained
            .get(&topic)?
            .ok_or("retained missing")?
            .payload,
        Bytes::from_static(b"payload")
    );
    for client_id in ["sub-a", "sub-b"] {
        assert!(
            shared.messages.next_offline(client_id)?.is_none(),
            "QoS 0 delivery must not enter a persistent offline queue"
        );
    }
    drop(peer);
    task.await?;
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn immediate_will_commits_retained_and_recipient_once_and_tolerates_quota() -> TestResult {
    use mqtt_proto::packet::LastWill;
    let path = temp_path("will");
    let shared = redb_shared(&path, |config| config.retained_max_entries = 1)?;
    add_offline_subscriber(&shared, "sub-a", "will/#")?;
    let occupied = TopicName::new("will/occupied")?;
    shared.retained.set(
        &occupied,
        Some(RetainedMessage::new(
            occupied.clone(),
            Bytes::from_static(b"old"),
            1,
        )),
    )?;
    let identity = crate::auth::Identity {
        principal: "anonymous".into(),
        client_id: "willer".into(),
        groups: Vec::new(),
    };
    let acl = shared.current_acl();
    let store = shared.recovery_db().ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    let refused_will = Some(
        LastWill::new(
            TopicName::new("will/refused")?,
            Bytes::from_static(b"first"),
            QoS::AtLeastOnce,
        )
        .retain(true),
    );
    super::super::will::publish_will(&shared, &identity, &acl, &refused_will, 0).await?;
    assert_eq!(store.commit_count(), 1);
    assert!(
        shared
            .retained
            .get(&TopicName::new("will/refused")?)?
            .is_none()
    );
    assert_eq!(
        shared
            .retained
            .get(&occupied)?
            .ok_or("old retained lost")?
            .payload,
        Bytes::from_static(b"old")
    );
    let entry = shared
        .messages
        .next_offline("sub-a")?
        .ok_or("will delivery missing")?;
    assert_eq!(entry.message.payload, Bytes::from_static(b"first"));
    assert!(
        shared
            .messages
            .promote_offline("sub-a", entry.sequence, None)?
    );

    shared.retained.set(&occupied, None)?;
    store.reset_commit_count();
    let accepted_will = Some(
        LastWill::new(
            TopicName::new("will/accepted")?,
            Bytes::from_static(b"second"),
            QoS::AtLeastOnce,
        )
        .retain(true),
    );
    super::super::will::publish_will(&shared, &identity, &acl, &accepted_will, 0).await?;
    assert_eq!(store.commit_count(), 1);
    assert_eq!(
        shared
            .retained
            .get(&TopicName::new("will/accepted")?)?
            .ok_or("will retained missing")?
            .payload,
        Bytes::from_static(b"second")
    );
    let entry = shared
        .messages
        .next_offline("sub-a")?
        .ok_or("accepted will delivery missing")?;
    assert_eq!(entry.message.payload, Bytes::from_static(b"second"));
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn zero_expiry_retained_publish_deletes_existing_without_quota_rejection() -> TestResult {
    let path = temp_path("zero-expiry");
    let shared = redb_shared(&path, |config| config.retained_max_entries = 1)?;
    let existing = TopicName::new("zero/existing")?;
    shared.retained.set(
        &existing,
        Some(RetainedMessage::new(
            existing.clone(),
            Bytes::from_static(b"old"),
            1,
        )),
    )?;
    let (mut peer, task) =
        open_checked(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await?;
    let other = TopicName::new("zero/other")?;
    let mut expired = publish("zero/other", b"expired", QoS::AtLeastOnce, 1, true)?;
    expired.props.insert(Property::MessageExpiryInterval(0))?;
    peer.send(Packet::Publish(expired)).await?;
    assert!(matches!(
        timeout(Duration::from_secs(2), peer.next())
            .await?
            .ok_or("closed before PUBACK")??,
        Packet::Puback(ack) if ack.packet_id == PacketId(1) && ack.reason == ReasonCode::Success
    ));
    assert!(shared.retained.get(&other)?.is_none());
    assert!(shared.retained.get(&existing)?.is_some());

    let mut clear = publish("zero/existing", b"gone", QoS::AtLeastOnce, 2, true)?;
    clear.props.insert(Property::MessageExpiryInterval(0))?;
    peer.send(Packet::Publish(clear)).await?;
    assert!(matches!(
        timeout(Duration::from_secs(2), peer.next())
            .await?
            .ok_or("closed before PUBACK")??,
        Packet::Puback(ack) if ack.packet_id == PacketId(2) && ack.reason == ReasonCode::Success
    ));
    assert!(shared.retained.get(&existing)?.is_none());
    drop(peer);
    task.await??;
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn zero_expiry_publish_does_not_evict_redb_offline_queue() -> TestResult {
    let path = temp_path("zero-offline");
    let shared = redb_shared(&path, |config| {
        config.offline_queue_max_entries = 1;
        config.overflow_policy = OverflowPolicy::DropOld;
    })?;
    add_offline_subscriber(&shared, "sub-zero", "zero-offline/#")?;
    let old = Message::new(
        TopicName::new("zero-offline/old")?,
        Bytes::from_static(b"old"),
        QoS::AtLeastOnce,
    );
    assert!(shared.messages.enqueue_offline(
        "sub-zero",
        &old,
        None,
        OfflineLimits {
            max_entries: 1,
            max_bytes: 4096,
            drop_old: true,
        },
    )?);
    let (mut peer, task) =
        open_checked(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await?;
    let mut expired = publish("zero-offline/new", b"expired", QoS::AtLeastOnce, 1, false)?;
    expired.props.insert(Property::MessageExpiryInterval(0))?;
    peer.send(Packet::Publish(expired)).await?;
    assert!(matches!(
        timeout(Duration::from_secs(2), peer.next())
            .await?
            .ok_or("closed before PUBACK")??,
        Packet::Puback(ack) if ack.packet_id == PacketId(1) && ack.reason == ReasonCode::Success
    ));
    let queued = shared
        .messages
        .next_offline("sub-zero")?
        .ok_or("valid offline delivery was evicted by an expired publish")?;
    assert_eq!(queued.message.payload, Bytes::from_static(b"old"));
    drop(peer);
    task.await??;
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn qos1_retained_publish_to_two_persistent_receivers_commits_once() -> TestResult {
    let path = temp_path("qos1");
    let shared = redb_shared(&path, |_| {})?;
    add_offline_subscriber(&shared, "sub-a", "batch/#")?;
    add_offline_subscriber(&shared, "sub-b", "batch/#")?;
    let (mut peer, task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let store = shared.recovery_db().ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    let topic = TopicName::new("batch/topic")?;
    peer.send(Packet::Publish(publish(
        "batch/topic",
        b"payload",
        QoS::AtLeastOnce,
        1,
        true,
    )?))
    .await?;
    let reply = timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before PUBACK")??;
    let Packet::Puback(ack) = reply else {
        return Err(format!("expected PUBACK, received {reply:?}").into());
    };
    assert_eq!(ack.reason, ReasonCode::Success);
    assert_eq!(ack.packet_id, PacketId(1));
    assert_eq!(store.commit_count(), 1);
    assert_eq!(
        shared
            .retained
            .get(&topic)?
            .ok_or("retained missing")?
            .payload,
        Bytes::from_static(b"payload")
    );
    for client_id in ["sub-a", "sub-b"] {
        let entry = shared
            .messages
            .next_offline(client_id)?
            .ok_or("offline entry missing")?;
        assert_eq!(entry.message.payload, Bytes::from_static(b"payload"));
    }
    assert!(shared.messages.list_inbound("publisher")?.is_empty());
    drop(peer);
    task.await?;
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn qos2_publish_and_pubrel_each_commit_once() -> TestResult {
    let path = temp_path("qos2");
    let shared = redb_shared(&path, |_| {})?;
    add_offline_subscriber(&shared, "sub-a", "batch/#")?;
    let (mut peer, task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let store = shared.recovery_db().ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    let topic = TopicName::new("batch/qos2")?;
    peer.send(Packet::Publish(publish(
        "batch/qos2",
        b"payload",
        QoS::ExactlyOnce,
        7,
        true,
    )?))
    .await?;
    let reply = timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before PUBREC")??;
    let Packet::Pubrec(rec) = reply else {
        return Err(format!("expected PUBREC, received {reply:?}").into());
    };
    assert_eq!(rec.reason, ReasonCode::Success);
    assert_eq!(store.commit_count(), 1);
    assert!(shared.retained.get(&topic)?.is_none());
    assert!(shared.messages.next_offline("sub-a")?.is_none());
    assert_eq!(shared.messages.list_inbound("publisher")?.len(), 1);
    peer.send(Packet::Pubrel(Pubrel {
        packet_id: PacketId(7),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await?;
    let reply = timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before PUBCOMP")??;
    let Packet::Pubcomp(comp) = reply else {
        return Err(format!("expected PUBCOMP, received {reply:?}").into());
    };
    assert_eq!(comp.reason, ReasonCode::Success);
    assert_eq!(store.commit_count(), 2);
    assert_eq!(
        shared
            .retained
            .get(&topic)?
            .ok_or("retained missing")?
            .payload,
        Bytes::from_static(b"payload")
    );
    let entry = shared
        .messages
        .next_offline("sub-a")?
        .ok_or("offline entry missing")?;
    assert_eq!(entry.message.payload, Bytes::from_static(b"payload"));
    assert!(shared.messages.list_inbound("publisher")?.is_empty());
    drop(peer);
    task.await?;
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn qos1_retained_quota_refusal_rolls_back_and_keeps_connection_usable() -> TestResult {
    let path = temp_path("quota");
    let shared = redb_shared(&path, |config| config.retained_max_entries = 1)?;
    add_offline_subscriber(&shared, "sub-a", "batch/#")?;
    let occupied = TopicName::new("batch/occupied")?;
    shared.retained.set(
        &occupied,
        Some(RetainedMessage::new(
            occupied.clone(),
            Bytes::from_static(b"old"),
            1,
        )),
    )?;
    let (mut peer, task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let store = shared.recovery_db().ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    let new_topic = TopicName::new("batch/new")?;
    peer.send(Packet::Publish(publish(
        "batch/new",
        b"payload",
        QoS::AtLeastOnce,
        1,
        true,
    )?))
    .await?;
    let reply = timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before negative PUBACK")??;
    let Packet::Puback(ack) = reply else {
        return Err(format!("expected PUBACK, received {reply:?}").into());
    };
    assert_eq!(ack.reason, ReasonCode::QuotaExceeded);
    assert_eq!(store.commit_count(), 0);
    assert!(shared.retained.get(&new_topic)?.is_none());
    assert_eq!(
        shared
            .retained
            .get(&occupied)?
            .ok_or("old retained lost")?
            .payload,
        Bytes::from_static(b"old")
    );
    assert!(shared.messages.next_offline("sub-a")?.is_none());
    assert!(shared.messages.list_inbound("publisher")?.is_empty());
    store.reset_commit_count();
    peer.send(Packet::Publish(publish(
        "batch/topic",
        b"second",
        QoS::AtLeastOnce,
        2,
        false,
    )?))
    .await?;
    let reply = timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before PUBACK")??;
    assert!(
        matches!(reply, Packet::Puback(ack) if ack.packet_id == PacketId(2) && ack.reason == ReasonCode::Success)
    );
    assert_eq!(store.commit_count(), 1);
    let entry = shared
        .messages
        .next_offline("sub-a")?
        .ok_or("offline entry missing")?;
    assert_eq!(entry.message.payload, Bytes::from_static(b"second"));
    drop(peer);
    task.await?;
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn qos2_pubrel_retained_quota_refusal_rolls_back_until_retransmit() -> TestResult {
    let path = temp_path("pubrel-quota");
    let shared = redb_shared(&path, |config| config.retained_max_entries = 2)?;
    add_offline_subscriber(&shared, "sub-a", "batch/#")?;
    let base = TopicName::new("batch/base")?;
    shared.retained.set(
        &base,
        Some(RetainedMessage::new(
            base.clone(),
            Bytes::from_static(b"base"),
            1,
        )),
    )?;
    let (mut peer, task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let store = shared.recovery_db().ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    let topic = TopicName::new("batch/new")?;
    peer.send(Packet::Publish(publish(
        "batch/new",
        b"payload",
        QoS::ExactlyOnce,
        5,
        true,
    )?))
    .await?;
    let reply = timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before PUBREC")??;
    let Packet::Pubrec(rec) = reply else {
        return Err(format!("expected PUBREC, received {reply:?}").into());
    };
    assert_eq!(rec.reason, ReasonCode::Success);
    assert_eq!(store.commit_count(), 1);
    assert!(shared.retained.get(&topic)?.is_none());
    assert_eq!(shared.messages.list_inbound("publisher")?.len(), 1);

    let fill = TopicName::new("batch/fill")?;
    shared.retained.set(
        &fill,
        Some(RetainedMessage::new(
            fill.clone(),
            Bytes::from_static(b"fill"),
            1,
        )),
    )?;
    store.reset_commit_count();
    peer.send(Packet::Pubrel(Pubrel {
        packet_id: PacketId(5),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await?;
    assert!(
        timeout(Duration::from_millis(200), peer.next())
            .await
            .is_err(),
        "refused PUBREL must not produce a response"
    );
    assert_eq!(store.commit_count(), 0);
    assert!(shared.messages.next_offline("sub-a")?.is_none());
    assert!(shared.retained.get(&topic)?.is_none());
    assert_eq!(shared.messages.list_inbound("publisher")?.len(), 1);

    shared.retained.set(&fill, None)?;
    store.reset_commit_count();
    peer.send(Packet::Pubrel(Pubrel {
        packet_id: PacketId(5),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await?;
    let reply = timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before PUBCOMP")??;
    let Packet::Pubcomp(comp) = reply else {
        return Err(format!("expected PUBCOMP, received {reply:?}").into());
    };
    assert_eq!(comp.reason, ReasonCode::Success);
    assert_eq!(store.commit_count(), 1);
    assert_eq!(
        shared.retained.get(&topic)?.ok_or("retained lost")?.payload,
        Bytes::from_static(b"payload")
    );
    let entry = shared
        .messages
        .next_offline("sub-a")?
        .ok_or("offline entry missing")?;
    assert_eq!(entry.message.payload, Bytes::from_static(b"payload"));
    assert!(shared.messages.list_inbound("publisher")?.is_empty());
    assert!(
        shared
            .messages
            .promote_offline("sub-a", entry.sequence, None)?
    );
    assert!(shared.messages.next_offline("sub-a")?.is_none());
    drop(peer);
    task.await?;
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn quota_rejected_recipient_keeps_other_recipients_in_one_commit() -> TestResult {
    let path = temp_path("partial");
    let shared = redb_shared(&path, |config| {
        config.offline_queue_max_entries = 1;
        config.overflow_policy = OverflowPolicy::DropNew;
    })?;
    add_offline_subscriber(&shared, "sub-ok", "batch/#")?;
    add_offline_subscriber(&shared, "sub-full", "batch/#")?;
    let limits = OfflineLimits {
        max_entries: 1,
        max_bytes: shared.config.offline_queue_max_bytes,
        drop_old: false,
    };
    assert!(shared.messages.enqueue_offline(
        "sub-full",
        &Message::new(
            TopicName::new("batch/old")?,
            Bytes::from_static(b"old"),
            QoS::AtLeastOnce,
        ),
        None,
        limits
    )?);
    let (mut peer, task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let store = shared.recovery_db().ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    peer.send(Packet::Publish(publish(
        "batch/topic",
        b"new",
        QoS::AtLeastOnce,
        1,
        false,
    )?))
    .await?;
    let reply = timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before PUBACK")??;
    assert!(
        matches!(reply, Packet::Puback(ack) if ack.packet_id == PacketId(1) && ack.reason == ReasonCode::Success)
    );
    assert_eq!(store.commit_count(), 1);
    let ok = shared
        .messages
        .next_offline("sub-ok")?
        .ok_or("accepted recipient missing")?;
    assert_eq!(ok.message.payload, Bytes::from_static(b"new"));
    let full = shared
        .messages
        .next_offline("sub-full")?
        .ok_or("full recipient lost old entry")?;
    assert_eq!(full.message.payload, Bytes::from_static(b"old"));
    drop(peer);
    task.await?;
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn online_persistent_delivery_uses_one_commit_per_phase() -> TestResult {
    let path = temp_path("online");
    let shared = redb_shared(&path, |_| {})?;
    let mut connect = Connect::new(ProtocolVersion::V5, "sub-online").clean_start(true);
    connect.props.insert(Property::SessionExpiryInterval(60))?;
    let (mut subscriber, subscriber_task) = super::will_lifecycle::open(&shared, connect).await;
    subscriber
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("batch/#")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await?;
    assert!(matches!(
        timeout(Duration::from_secs(2), subscriber.next())
            .await?
            .ok_or("closed before SUBACK")??,
        Packet::Suback(_)
    ));
    let (mut peer, task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await;
    let store = shared.recovery_db().ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    peer.send(Packet::Publish(publish(
        "batch/online",
        b"payload",
        QoS::AtLeastOnce,
        1,
        false,
    )?))
    .await?;
    let reply = timeout(Duration::from_secs(2), peer.next())
        .await?
        .ok_or("closed before PUBACK")??;
    assert!(
        matches!(&reply, Packet::Puback(ack) if ack.reason == ReasonCode::Success),
        "unexpected publisher reply: {reply:?}"
    );
    let delivery = timeout(Duration::from_secs(2), subscriber.next())
        .await?
        .ok_or("subscriber closed before publication")??;
    let Packet::Publish(delivery) = delivery else {
        return Err(format!("expected PUBLISH, received {delivery:?}").into());
    };
    assert_eq!(delivery.payload, Bytes::from_static(b"payload"));
    let broker_pid = delivery.packet_id.ok_or("delivered QoS 1 has no ID")?;
    subscriber
        .send(Packet::Puback(Puback {
            packet_id: broker_pid,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await?;
    subscriber.send(Packet::Pingreq).await?;
    assert!(matches!(
        timeout(Duration::from_secs(2), subscriber.next())
            .await?
            .ok_or("subscriber closed before PINGRESP")??,
        Packet::Pingresp
    ));
    // Sender batch, offline-to-outbound promotion, and publisher ACK clearing each commit once.
    assert_eq!(store.commit_count(), 3);
    assert!(shared.messages.next_offline("sub-online")?.is_none());
    assert!(
        shared
            .messages
            .list_outbound_state("sub-online")?
            .is_empty()
    );
    assert!(shared.messages.list_inbound("publisher")?.is_empty());
    drop(peer);
    task.await?;
    drop(subscriber);
    subscriber_task.await?;
    release(shared, &path).await;
    Ok(())
}

#[tokio::test]
async fn commit_failure_prevents_publish_acknowledgment_and_rolls_back() -> TestResult {
    let path = temp_path("failure");
    let shared = redb_shared(&path, |_| {})?;
    add_offline_subscriber(&shared, "sub-a", "batch/#")?;
    let (mut peer, task) =
        open_checked(&shared, Connect::new(ProtocolVersion::V5, "publisher")).await?;
    let store = shared.recovery_db().ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    store.fail_next_commit();
    let topic = TopicName::new("batch/fail")?;
    peer.send(Packet::Publish(publish(
        "batch/fail",
        b"payload",
        QoS::AtLeastOnce,
        1,
        true,
    )?))
    .await?;
    match timeout(Duration::from_secs(2), peer.next()).await? {
        None | Some(Err(_)) => {}
        Some(Ok(packet)) => {
            return Err(format!("uncommitted state reached the wire: {packet:?}").into());
        }
    }
    let result = task.await?;
    assert!(
        matches!(result, Err(BrokerError::Store(_))),
        "unexpected connection result: {result:?}"
    );
    assert!(shared.retained.get(&topic)?.is_none());
    assert!(shared.messages.next_offline("sub-a")?.is_none());
    assert!(shared.messages.list_inbound("publisher")?.is_empty());
    drop(peer);
    shared.request_shutdown();
    drop(shared);
    let _ = std::fs::remove_file(&path);
    Ok(())
}
