use super::*;
use crate::auth::Identity;
use crate::config::OverflowPolicy;
use crate::registry::{ConnCmd, ConnectionClose, ConnectionHandle};
use mqtt_proto::{Message, TopicFilter, TopicName};
use mqtt_router::{RecipientBuffers, SubscribeEntry};

#[test]
fn persistent_online_queue_obeys_storage_limits_and_metrics() {
    super::metrics::run(async |recorder| {
        for policy in [
            OverflowPolicy::DropNew,
            OverflowPolicy::DropOld,
            OverflowPolicy::Disconnect,
        ] {
            let shared = default_shared(BrokerConfig {
                offline_queue_max_entries: 1,
                overflow_policy: policy,
                ..BrokerConfig::default()
            })
            .unwrap();
            shared
                .sessions
                .save_session(&StoredSession::new("durable", false).principal("anonymous"))
                .unwrap();
            let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
            let handle = ConnectionHandle::new(sender, "anonymous".into(), true);
            let mut control = handle.control();
            shared.registry.register("durable", handle);
            shared.router.subscribe(SubscribeEntry {
                client_id: "durable".into(),
                filter: TopicFilter::new("queue/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
                shared_group: None,
            });
            let accepted = recorder.count("mqtt_offline_enqueued_total");
            let refused = recorder.count("mqtt_offline_dropped_total");
            let disconnected = recorder.count("mqtt_slow_consumer_disconnects");
            for payload in [b"first".as_slice(), b"second".as_slice()] {
                super::super::routing::fanout(
                    &shared,
                    "sender",
                    &Identity {
                        principal: "anonymous".into(),
                        client_id: "sender".into(),
                        groups: Vec::new(),
                    },
                    &Message::new(
                        TopicName::new("queue/data").unwrap(),
                        Bytes::copy_from_slice(payload),
                        QoS::AtLeastOnce,
                    ),
                    &mut RecipientBuffers::new(),
                )
                .await
                .unwrap();
            }
            let drop_old = matches!(policy, OverflowPolicy::DropOld);
            let entry = shared.messages.next_offline("durable").unwrap().unwrap();
            assert_eq!(
                entry.message.payload.as_ref(),
                if drop_old {
                    b"second".as_slice()
                } else {
                    b"first".as_slice()
                }
            );
            assert_eq!(
                recorder.count("mqtt_offline_enqueued_total") - accepted,
                if drop_old { 2 } else { 1 }
            );
            assert_eq!(
                recorder.count("mqtt_offline_dropped_total") - refused,
                u64::from(!drop_old)
            );
            assert_eq!(recorder.count("mqtt_publish_enqueued_total"), 0);
            assert_eq!(recorder.gauge("mqtt_queue_bytes"), 0.0);
            assert!(matches!(receiver.try_recv(), Ok(ConnCmd::ReplayStored)));
            assert!(receiver.try_recv().is_err());
            if matches!(policy, OverflowPolicy::Disconnect) {
                assert_eq!(
                    recorder.count("mqtt_slow_consumer_disconnects") - disconnected,
                    1
                );
                assert!(matches!(
                    control.wait().await,
                    ConnectionClose::Disconnect(0x97)
                ));
            } else {
                assert_eq!(
                    recorder.count("mqtt_slow_consumer_disconnects") - disconnected,
                    0
                );
            }
        }
    });
}
