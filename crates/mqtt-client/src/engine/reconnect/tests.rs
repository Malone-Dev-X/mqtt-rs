use super::*;
use mqtt_proto::properties::Property;
use mqtt_proto::topic::TopicName;
use tokio::sync::oneshot;

#[test]
fn offline_decision_checks_qos_and_queue_bounds() -> Result<(), Box<dyn std::error::Error>> {
    let message = |qos| {
        Message::new(
            TopicName::from_utf8_unchecked("budget"),
            bytes::Bytes::from_static(b"x"),
            qos,
        )
    };
    let cfg = ClientConfig {
        offline_queue_max_entries: 1,
        offline_queue_max_bytes: 1024,
        outbound_queue_max_bytes: 1024,
        outbound_queue_max_entries: 1,
        ..ClientConfig::default()
    };
    let offline = Offline::default();
    assert!(matches!(
        offline.decide(&message(QoS::AtMostOnce), &cfg),
        Err(ClientError::NotConnected)
    ));
    assert!(matches!(
        offline.decide(&message(QoS::AtLeastOnce), &cfg),
        Ok(PublishResult::QueuedOffline)
    ));

    let mut full = Offline::default();
    full.messages.push_back(message(QoS::AtLeastOnce));
    assert!(matches!(
        full.decide(&message(QoS::AtLeastOnce), &cfg),
        Err(ClientError::OfflineQueueFull { max: 1 })
    ));

    let bytes = message(QoS::AtLeastOnce).buffered_size();
    let offline_limit = u64::try_from(bytes)?;
    let tight = ClientConfig {
        offline_queue_max_bytes: offline_limit - 1,
        ..cfg.clone()
    };
    assert!(matches!(
        offline.decide(&message(QoS::AtLeastOnce), &tight),
        Err(ClientError::OfflineQueueFull { .. })
    ));

    let outbound_tight = ClientConfig {
        outbound_queue_max_bytes: bytes - 1,
        ..cfg.clone()
    };
    assert!(matches!(
        offline.decide(&message(QoS::AtLeastOnce), &outbound_tight),
        Err(ClientError::OfflineQueueFull { .. })
    ));

    let no_outbound_entries = ClientConfig {
        outbound_queue_max_entries: 0,
        ..cfg
    };
    assert!(matches!(
        offline.decide(&message(QoS::AtLeastOnce), &no_outbound_entries),
        Err(ClientError::OfflineQueueFull { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn offline_budget_counts_properties_before_claiming_acceptance()
-> Result<(), Box<dyn std::error::Error>> {
    let cfg = ClientConfig {
        offline_queue_max_bytes: 512,
        ..ClientConfig::default()
    };
    let mut offline = Offline::default();
    let mut props = Properties::new();
    props.insert(Property::ContentType("x".repeat(1024)))?;
    let (reply, result) = oneshot::channel();
    offline.command(
        Some(Command::Publish {
            message: Message::new(
                TopicName::new("budget")?,
                bytes::Bytes::new(),
                QoS::AtLeastOnce,
            )
            .properties(props),
            reply,
        }),
        &cfg,
        &crate::persistence::disabled_handle(),
    );
    assert!(matches!(
        result.await?,
        Err(ClientError::OfflineQueueFull { .. })
    ));
    assert!(offline.messages.is_empty());
    Ok(())
}
