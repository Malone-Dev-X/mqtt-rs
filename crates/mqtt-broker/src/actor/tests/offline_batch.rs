use super::*;
use crate::auth::Identity;
use crate::broker_shared::shared_with_backend;
use crate::config::StoreBackend;
use crate::store::OfflineLimits;
use futures::StreamExt;
use mqtt_codec::MqttCodec;
use mqtt_proto::{Message, TopicName};
use mqtt_router::RecipientBuffers;
use std::time::Duration;
use tokio::time::timeout;
use tokio_util::codec::{Framed, FramedWrite};

fn temp_path(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "mqtt-offline-batch-{label}-{}-{}.redb",
        std::process::id(),
        rand::random::<u64>()
    ))
}

fn identity() -> Identity {
    Identity {
        principal: "anonymous".into(),
        client_id: "replay".into(),
        groups: Vec::new(),
    }
}

fn queued(topic: &str, payload: &'static [u8]) -> Message {
    Message::new(
        TopicName::new(topic).unwrap(),
        Bytes::from_static(payload),
        QoS::AtLeastOnce,
    )
}

fn store_message(
    shared: &BrokerShared,
    message: &Message,
    expiry_at: Option<Instant>,
) -> Result<(), Box<dyn std::error::Error>> {
    let limits = OfflineLimits {
        max_entries: 10,
        max_bytes: 4096,
        drop_old: false,
    };
    assert!(
        shared
            .messages
            .enqueue_offline(&identity().client_id, message, expiry_at, limits)?
    );
    Ok(())
}

async fn next_publish(
    peer: &mut Framed<tokio::io::DuplexStream, MqttCodec>,
) -> Option<mqtt_proto::packet::Publish> {
    match timeout(Duration::from_secs(2), peer.next()).await {
        Ok(Some(Ok(Packet::Publish(publish)))) => Some(publish),
        _ => None,
    }
}

#[test]
fn replay_batches_expired_and_admitted_entries_and_skips_metrics_on_failure() {
    super::metrics::run(async |recorder| {
        let path = temp_path("replay");
        let shared = shared_with_backend(BrokerConfig {
            store_backend: StoreBackend::Redb(path.clone()),
            ..BrokerConfig::default()
        })
        .unwrap();
        let expired_at = Instant::now() - Duration::from_secs(1);
        store_message(&shared, &queued("batch/0", b"zero"), None).unwrap();
        store_message(&shared, &queued("batch/1", b"one"), Some(expired_at)).unwrap();
        store_message(&shared, &queued("batch/2", b"two"), None).unwrap();
        let store = shared.recovery_db().cloned().unwrap();
        store.reset_commit_count();
        store.fail_next_commit();

        let (first_writer, _first_reader) = tokio::io::duplex(64 * 1024);
        let mut first_writer = FramedWrite::new(
            first_writer,
            MqttCodec::with_default_limit(ProtocolVersion::V5),
        );
        let mut failed = Session::new(SessionConfig::new(SessionRole::Server));
        assert!(
            super::super::offline::replay_offline(
                &mut failed,
                &shared,
                &identity(),
                &mut first_writer,
                &mut RecipientBuffers::new(),
            )
            .await
            .is_err()
        );
        assert_eq!(store.commit_count(), 0);
        assert_eq!(
            shared.messages.list_outbound_state("replay").unwrap().len(),
            0
        );
        assert_eq!(
            shared
                .messages
                .next_offline("replay")
                .unwrap()
                .unwrap()
                .sequence,
            0
        );
        assert_eq!(recorder.count("mqtt_offline_expired_total"), 0);

        let (writer, reader) = tokio::io::duplex(64 * 1024);
        let mut writer =
            FramedWrite::new(writer, MqttCodec::with_default_limit(ProtocolVersion::V5));
        let mut session = Session::new(SessionConfig::new(SessionRole::Server));
        super::super::offline::replay_offline(
            &mut session,
            &shared,
            &identity(),
            &mut writer,
            &mut RecipientBuffers::new(),
        )
        .await
        .unwrap();
        let mut peer = Framed::new(reader, MqttCodec::with_default_limit(ProtocolVersion::V5));
        let first_publish = next_publish(&mut peer).await.unwrap();
        assert_eq!(first_publish.payload, Bytes::from_static(b"zero"));
        let last_publish = next_publish(&mut peer).await.unwrap();
        assert_eq!(last_publish.payload, Bytes::from_static(b"two"));
        assert_eq!(store.commit_count(), 1);
        assert_eq!(recorder.count("mqtt_offline_expired_total"), 1);
        assert!(shared.messages.next_offline("replay").unwrap().is_none());
        assert_eq!(
            shared.messages.list_outbound_state("replay").unwrap().len(),
            2
        );
        drop(peer);
        drop(writer);
        drop(session);
        drop(failed);
        drop(first_writer);
        drop(shared);
        let _ = std::fs::remove_file(path);
    });
}
