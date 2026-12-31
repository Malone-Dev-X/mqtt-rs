use super::*;
use std::time::Duration;

#[tokio::test]
async fn queued_live_delivery_recomputes_remaining_expiry_on_dequeue()
-> Result<(), Box<dyn std::error::Error>> {
    let (tx, mut rx) = mpsc::channel(1);
    let handle = ConnectionHandle::new(tx, "alice".into(), false);
    let mut message = mqtt_proto::Message::new(
        mqtt_proto::TopicName::new("state/test")?,
        bytes::Bytes::new(),
        mqtt_proto::QoS::AtMostOnce,
    );
    message
        .properties
        .insert(mqtt_proto::Property::MessageExpiryInterval(60))?;
    let now = std::time::Instant::now();
    handle
        .try_deliver_until(
            crate::deliver::RoutedPublish {
                msg: message,
                options: mqtt_proto::SubscribeOptions::new(mqtt_proto::QoS::AtMostOnce),
                client_id: "receiver".into(),
                sub_ids: Vec::new(),
                is_retained_delivery: false,
            },
            Some(now + Duration::from_secs(60)),
        )
        .map_err(|_| "delivery refused")?;
    let Some(ConnCmd::Deliver(queued)) = rx.recv().await else {
        return Err("missing delivery".into());
    };
    let publish = queued.into_publish_at(now + Duration::from_secs(30));
    assert_eq!(
        publish
            .msg
            .properties
            .get(mqtt_proto::PropertyId::MessageExpiryInterval),
        Some(&mqtt_proto::Property::MessageExpiryInterval(30))
    );
    Ok(())
}

#[tokio::test]
async fn cancellation_survives_full_queue_and_late_receiver() {
    let (tx, _rx) = mpsc::channel(1);
    assert!(tx.try_send(ConnCmd::Shutdown).is_ok());
    let handle = ConnectionHandle::new(tx, "alice".into(), true);
    handle.disconnect(0x8e);
    let mut control = handle.control();
    assert!(matches!(
        control.wait().await,
        ConnectionClose::Disconnect(0x8e)
    ));
}

#[tokio::test]
async fn handoff_waits_for_completion_after_control_signal() {
    let (tx, _rx) = mpsc::channel(1);
    let handle = ConnectionHandle::new(tx, "alice".into(), true);
    let registry = Registry::new();
    registry.register("same", handle.clone());
    let completion = handle.completion(&registry, "same");
    handle.disconnect(0x8e);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), handle.wait_finished())
            .await
            .is_err()
    );
    drop(completion);
    assert!(registry.is_empty());
    assert!(
        tokio::time::timeout(Duration::from_secs(1), handle.wait_finished())
            .await
            .is_ok()
    );
}

#[test]
fn stale_instance_cannot_unregister_replacement() {
    let registry = Registry::new();
    let (old, _old_rx) = mpsc::channel(1);
    let (new, _new_rx) = mpsc::channel(1);
    registry.register(
        "same",
        ConnectionHandle::new(old.clone(), "alice".into(), true),
    );
    registry.register(
        "same",
        ConnectionHandle::new(new.clone(), "alice".into(), true),
    );
    assert!(!registry.remove("same", &old));
    assert_eq!(registry.len(), 1);
    assert!(registry.remove("same", &new));
    assert!(registry.is_empty());
}

#[tokio::test]
async fn unused_admission_locks_are_reclaimed() {
    let registry = Registry::new();
    for id in 0..100 {
        drop(registry.admission(&id.to_string()).await);
    }
    assert!(registry.admissions.is_empty());
    let first = registry.admission("shared").await;
    let second = registry.admission("shared");
    tokio::pin!(second);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut second)
            .await
            .is_err()
    );
    drop(first);
    drop(second.await);
    assert!(registry.admissions.is_empty());
}

#[tokio::test]
async fn cancelled_admission_waiter_does_not_leak_lock_entry() {
    let registry = Registry::new();
    let first = registry.admission("shared").await;
    {
        let waiting = registry.admission("shared");
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut waiting)
                .await
                .is_err()
        );
        drop(first);
    }
    assert!(registry.admissions.is_empty());
}
