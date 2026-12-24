use super::*;
use crate::broker_shared::default_shared;
use crate::config::BrokerConfig;
use crate::metrics::tests::Recorder;
use crate::registry::{ConnCmd, ConnectionHandle};
use mqtt_proto::{ProtocolVersion, SubscribeOptions, TopicFilter};
use mqtt_router::SubscribeEntry;
use tokio::sync::mpsc;

fn subscriber(
    shared: &BrokerShared,
    client_id: &str,
    max_packet_size: u32,
    subscription_id: Option<u32>,
) -> Result<mpsc::Receiver<ConnCmd>, Box<dyn std::error::Error>> {
    let (sender, receiver) = mpsc::channel(1);
    shared.registry.register(
        client_id,
        ConnectionHandle::new(sender, "anonymous".into(), false)
            .with_outbound_limit(ProtocolVersion::V5, max_packet_size),
    );
    let mut options = SubscribeOptions::new(QoS::AtMostOnce);
    options.subscription_id = subscription_id;
    shared.router.subscribe(SubscribeEntry {
        client_id: client_id.into(),
        filter: TopicFilter::new(paths::CONNECTIONS)?,
        options,
        shared_group: None,
    });
    Ok(receiver)
}

#[test]
fn oversized_system_topic_does_not_displace_a_fitting_update()
-> Result<(), Box<dyn std::error::Error>> {
    let recorder = Recorder::default();
    ::metrics::with_local_recorder(&recorder, || {
        let shared = default_shared(BrokerConfig::default())?;
        let mut small = subscriber(&shared, "small", 32, None)?;
        let mut large = subscriber(&shared, "large", 128, None)?;
        publish_sys_topic(&shared, paths::CONNECTIONS, &[0; 64]);
        publish_sys_topic(&shared, paths::CONNECTIONS, b"1");

        assert!(matches!(small.try_recv(), Ok(ConnCmd::Deliver(p))
            if p.publish.msg.payload.as_ref() == b"1"));
        assert!(matches!(large.try_recv(), Ok(ConnCmd::Deliver(p))
            if p.publish.msg.payload.as_ref() == [0; 64]));
        assert!(small.try_recv().is_err());
        assert!(large.try_recv().is_err());
        assert_eq!(recorder.count("mqtt_packet_too_large_dropped_total"), 1);
        assert_eq!(recorder.count("mqtt_publish_enqueued_total"), 2);
        assert_eq!(recorder.count("mqtt_dropped_outbound_total"), 0);
        assert_eq!(recorder.count("mqtt_slow_consumer_disconnects"), 0);
        assert_eq!(recorder.gauge("mqtt_queue_depth"), 0.0);
        assert_eq!(recorder.gauge("mqtt_queue_bytes"), 0.0);
        Ok(())
    })
}

#[test]
fn system_topic_size_check_includes_recipient_subscription_identifiers()
-> Result<(), Box<dyn std::error::Error>> {
    let recorder = Recorder::default();
    ::metrics::with_local_recorder(&recorder, || {
        let shared = default_shared(BrokerConfig::default())?;
        // The plain frame is exactly 29 bytes; Subscription Identifier 128 adds three.
        let mut plain = subscriber(&shared, "plain", 29, None)?;
        let mut tagged = subscriber(&shared, "tagged", 29, Some(128))?;
        publish_sys_topic(&shared, paths::CONNECTIONS, b"1");

        assert!(matches!(plain.try_recv(), Ok(ConnCmd::Deliver(p))
            if p.publish.msg.payload.as_ref() == b"1"));
        assert!(tagged.try_recv().is_err());
        assert_eq!(recorder.count("mqtt_packet_too_large_dropped_total"), 1);
        assert_eq!(recorder.count("mqtt_publish_enqueued_total"), 1);
        Ok(())
    })
}
