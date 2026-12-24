use super::delivery::deliver_online;
use super::*;
use crate::broker_shared::default_shared;
use crate::config::BrokerConfig;
use crate::registry::ConnectionHandle;
use mqtt_proto::{QoS, TopicName};

#[test]
fn overflow_reports_the_first_cause_once_without_message_data()
-> Result<(), Box<dyn std::error::Error>> {
    // Parallel tests hit the same tracing callsite with no subscriber installed.
    // Isolate registration and capture without changing the suite's global filter.
    if std::env::var_os("MQTT_TEST_OVERFLOW_CAPTURE").is_none() {
        let result = std::process::Command::new(std::env::current_exe()?)
            .env("MQTT_TEST_OVERFLOW_CAPTURE", "1")
            .arg("overflow_reports_the_first_cause_once_without_message_data")
            .output()?;
        assert!(result.status.success(), "{result:?}");
        assert!(String::from_utf8(result.stdout)?.contains("1 passed"));
        return Ok(());
    }
    #[derive(Clone, Default)]
    struct Log(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .map_err(|_| std::io::Error::other("log lock poisoned"))?
                .write(bytes)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let output = Log::default();
    let writer = output.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let shared = default_shared(BrokerConfig::default())?;
    for limit in [1, 4096] {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let handle =
            ConnectionHandle::new(tx, "anonymous".into(), false).with_delivery_byte_limit(limit);
        let publish = Publish::new(
            TopicName::new("private-topic")?,
            bytes::Bytes::from_static(b"private-data"),
            QoS::AtMostOnce,
        );
        for _ in 0..3 {
            deliver_online(
                &handle,
                &shared,
                "reader",
                RoutedPublish::from_publish(
                    &publish,
                    "reader",
                    mqtt_proto::SubscribeOptions::new(QoS::AtMostOnce),
                    vec![],
                ),
            );
        }
    }
    let log = String::from_utf8(output.0.lock().map_err(|_| "log lock poisoned")?.clone())?;
    assert_eq!(log.matches("refusal=full").count(), 1, "{log}");
    assert_eq!(log.matches("refusal=byte_limit").count(), 1);
    assert_eq!(log.matches("reason_code=151").count(), 2);
    assert_eq!(log.matches("client_id=reader").count(), 2);
    assert!(!log.contains("private-"));
    Ok(())
}

#[tokio::test]
async fn full_delivery_queue_cannot_block_slow_consumer_disconnect()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig::default())?;
    let (sender, _receiver) = tokio::sync::mpsc::channel(1);
    let handle = ConnectionHandle::new(sender, "anonymous".into(), false);
    let mut control = handle.control();
    for _ in 0..2 {
        let publish = Publish::new(
            TopicName::new("slow")?,
            bytes::Bytes::new(),
            QoS::AtLeastOnce,
        );
        deliver_online(
            &handle,
            &shared,
            "slow",
            RoutedPublish::from_publish(
                &publish,
                "slow",
                mqtt_proto::SubscribeOptions::new(QoS::AtLeastOnce),
                vec![],
            ),
        );
    }
    assert!(matches!(
        tokio::time::timeout(Duration::from_millis(100), control.wait()).await?,
        crate::registry::ConnectionClose::Disconnect(0x97)
    ));
    Ok(())
}

#[tokio::test]
async fn property_bytes_can_overflow_delivery_budget_before_the_entry_limit()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig::default())?;
    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    // Small byte budget: a representable property alone must exceed it.
    let handle =
        ConnectionHandle::new(sender, "anonymous".into(), false).with_delivery_byte_limit(1024);
    let mut control = handle.control();
    let mut publish = Publish::new(
        TopicName::new("large")?,
        bytes::Bytes::new(),
        QoS::AtLeastOnce,
    );
    publish
        .props
        .insert(Property::ContentType("x".repeat(2048)))?;
    deliver_online(
        &handle,
        &shared,
        "large",
        RoutedPublish::from_publish(
            &publish,
            "large",
            mqtt_proto::SubscribeOptions::new(QoS::AtLeastOnce),
            vec![],
        ),
    );
    assert!(matches!(
        tokio::time::timeout(Duration::from_millis(100), control.wait()).await?,
        crate::registry::ConnectionClose::Disconnect(0x97)
    ));
    assert!(receiver.try_recv().is_err());
    Ok(())
}
