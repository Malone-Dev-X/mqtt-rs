use super::*;
use crate::auth::Identity;
use crate::metrics::tests::Recorder;
use futures::{SinkExt, StreamExt};
use mqtt_proto::{Message, TopicFilter, TopicName};
use mqtt_router::{RecipientBuffers, SubscribeEntry};
use std::sync::atomic::Ordering;

pub(super) fn run(test: impl AsyncFnOnce(&Recorder)) {
    let recorder = Recorder::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    ::metrics::with_local_recorder(&recorder, || runtime.block_on(test(&recorder)));
}

fn message() -> Message {
    Message::new(
        TopicName::new("metrics/data").unwrap(),
        Bytes::from_static(b"data"),
        QoS::AtLeastOnce,
    )
}

async fn route(shared: &Arc<BrokerShared>) {
    let identity = Identity {
        principal: "anonymous".into(),
        client_id: "sender".into(),
        groups: Vec::new(),
    };
    super::super::routing::fanout(
        shared,
        "sender",
        &identity,
        &message(),
        &mut RecipientBuffers::new(),
    )
    .await
    .unwrap();
}

fn subscribe(shared: &BrokerShared, client_id: &str) {
    shared.router.subscribe(SubscribeEntry {
        client_id: client_id.into(),
        filter: TopicFilter::new("metrics/#").unwrap(),
        options: SubscribeOptions::new(QoS::AtLeastOnce),
        shared_group: None,
    });
}

#[test]
fn repeated_refusals_request_one_disconnect_and_release_queue_bytes() {
    run(async |recorder| {
        let shared = default_shared(BrokerConfig::default()).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let handle = crate::registry::ConnectionHandle::new(tx, "anonymous".into(), false);
        let mut control = handle.control();
        shared.registry.register("queued", handle);
        subscribe(&shared, "queued");
        for _ in 0..3 {
            route(&shared).await;
        }
        assert_eq!(recorder.count("mqtt_dropped_outbound_total"), 2);
        assert_eq!(recorder.count("mqtt_slow_consumer_disconnects"), 1);
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(1), control.wait()).await,
            Ok(crate::registry::ConnectionClose::Disconnect(0x97))
        ));
        drop(rx);
        assert_eq!(recorder.gauge("mqtt_queue_bytes"), 0.0);
        route(&shared).await;
        assert_eq!(recorder.count("mqtt_slow_consumer_disconnects"), 1);
        assert_eq!(recorder.count("mqtt_dropped_outbound_total"), 3);
    });
}

#[test]
fn metric_queue_acceptance_is_distinct_from_writes_and_drop() {
    run(async |recorder| {
        let shared = default_shared(BrokerConfig {
            overflow_policy: crate::config::OverflowPolicy::DropNew,
            ..BrokerConfig::default()
        })
        .unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        shared.registry.register(
            "queued",
            crate::registry::ConnectionHandle::new(tx, "anonymous".into(), false),
        );
        subscribe(&shared, "queued");
        route(&shared).await;
        route(&shared).await;
        assert_eq!(
            shared.sys_messages_sent.load(Ordering::Relaxed),
            0,
            "queue admission is not a write"
        );
        assert_eq!(recorder.count("mqtt_publish_enqueued_total"), 1);
        assert_eq!(recorder.count("mqtt_dropped_outbound_total"), 1);
        assert_eq!(recorder.gauge("mqtt_queue_depth"), 1.0);
        assert!(recorder.gauge("mqtt_queue_bytes") > 4.0);
        drop(rx);
        assert_eq!(recorder.gauge("mqtt_queue_depth"), 0.0);
        assert_eq!(recorder.gauge("mqtt_queue_bytes"), 0.0);
    });
}

#[test]
fn metric_route_latency_records_histogram_observations() {
    run(async |recorder| {
        let shared = default_shared(BrokerConfig::default()).unwrap();
        route(&shared).await;
        route(&shared).await;
        assert_eq!(
            recorder
                .value("mqtt_route_match_duration_seconds")
                .histogram
                .lock()
                .len(),
            2
        );
    });
}

#[test]
fn metric_written_publish_is_acknowledged_once_and_releases_inflight() {
    run(async |recorder| {
        let shared = default_shared(BrokerConfig::default()).unwrap();
        let (mut peer, task) =
            super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "written"))
                .await;
        subscribe(&shared, "written");
        route(&shared).await;
        let Packet::Publish(publish) = peer.next().await.unwrap().unwrap() else {
            unreachable!()
        };
        assert_eq!(recorder.count("mqtt_publish_sent_total"), 1);
        assert_eq!(shared.sys_messages_sent.load(Ordering::Relaxed), 1);
        assert_eq!(shared.sys_bytes_sent.load(Ordering::Relaxed), 4);
        assert_eq!(recorder.count("mqtt_publish_acknowledged_total"), 0);
        assert_eq!(recorder.gauge("mqtt_inflight"), 1.0);
        for _ in 0..2 {
            peer.send(Packet::Puback(mqtt_proto::packet::Puback {
                packet_id: publish.packet_id.unwrap(),
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await
            .unwrap();
            peer.send(Packet::Pingreq).await.unwrap();
            assert!(matches!(peer.next().await, Some(Ok(Packet::Pingresp))));
        }
        assert_eq!(recorder.count("mqtt_publish_acknowledged_total"), 1);
        assert_eq!(recorder.gauge("mqtt_inflight"), 0.0);
        assert_eq!(recorder.gauge("mqtt_queue_bytes"), 0.0);
        drop(peer);
        task.await.unwrap();
        assert_eq!(recorder.gauge("mqtt_active_connections"), 0.0);
    });
}

#[test]
fn metric_persistent_sessions_tracks_recovery_and_expiry() {
    use crate::store::{InMemorySessionStore, SessionStore, StoredSession};
    run(async |recorder| {
        let sessions = Arc::new(InMemorySessionStore::default());
        sessions
            .save_session(
                &StoredSession::new("saved", false)
                    .principal("anonymous")
                    .expiry_at(Some(Instant::now() + Duration::from_secs(10))),
            )
            .unwrap();
        let shared = BrokerShared::builder(BrokerConfig::default())
            .router(Arc::new(mqtt_router::Router::new(
                mqtt_router::SharedStrategy::RoundRobin,
            )))
            .sessions(sessions)
            .build()
            .unwrap();
        assert_eq!(recorder.gauge("mqtt_persistent_sessions"), 1.0);
        super::super::expiry::sweep_once(&shared, Instant::now() + Duration::from_secs(11))
            .await
            .unwrap();
        assert_eq!(recorder.gauge("mqtt_persistent_sessions"), 0.0);
    });
}

#[test]
fn metric_store_failure_is_counted_without_a_publish_write() {
    use mqtt_session::session::Action;
    use tokio_util::codec::FramedWrite;
    run(async |recorder| {
        let shared = Arc::new(
            BrokerShared::builder(BrokerConfig::default())
                .router(Arc::new(mqtt_router::Router::new(
                    mqtt_router::SharedStrategy::RoundRobin,
                )))
                .messages(Arc::new(super::store_failures::FailedWrites))
                .build()
                .unwrap(),
        );
        let mut session = Session::new(SessionConfig::new(SessionRole::Server));
        let actions = session.handle(Event::Send(message()), Instant::now());
        assert!(matches!(actions.first(), Some(Action::Persist(_))));
        let (writer, _reader) = tokio::io::duplex(1024);
        let identity = Identity {
            principal: "anonymous".into(),
            client_id: "failure".into(),
            groups: Vec::new(),
        };
        let result = super::super::actions::apply(
            actions,
            &shared,
            "failure",
            &identity,
            &mut FramedWrite::new(
                writer,
                mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
            ),
            &mut RecipientBuffers::new(),
            &mut session,
        )
        .await;
        assert!(matches!(result, Err(crate::error::BrokerError::Store(_))));
        assert_eq!(recorder.count("mqtt_store_errors_total"), 1);
        assert_eq!(recorder.count("mqtt_publish_sent_total"), 0);
        assert_eq!(recorder.count("mqtt_publish_acknowledged_total"), 0);
    });
}

#[test]
fn metric_malformed_packet_counts_one_protocol_error() {
    use tokio::io::AsyncWriteExt;
    run(async |recorder| {
        let shared = default_shared(BrokerConfig::default()).unwrap();
        let (mut peer, task) =
            super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "malformed"))
                .await;
        peer.get_mut().write_all(&[0xc1, 0]).await.unwrap();
        task.await.unwrap();
        assert_eq!(recorder.count("mqtt_protocol_errors_total"), 1);
        assert_eq!(recorder.gauge("mqtt_active_connections"), 0.0);
    });
}
