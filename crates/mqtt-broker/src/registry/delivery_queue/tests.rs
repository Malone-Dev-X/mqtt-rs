use super::*;
use crate::registry::{ConnectionHandle, DeliveryRefusal};
use mqtt_proto::{Message, QoS, SubscribeOptions, TopicName};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn routed(payload: &'static [u8]) -> Result<RoutedPublish, Box<dyn std::error::Error>> {
    Ok(RoutedPublish {
        msg: Message::new(
            TopicName::new("queue/topic")?,
            bytes::Bytes::from_static(payload),
            QoS::AtMostOnce,
        ),
        options: SubscribeOptions::new(QoS::AtMostOnce),
        client_id: "receiver".into(),
        sub_ids: Vec::new(),
        is_retained_delivery: false,
    })
}

#[tokio::test]
async fn drop_old_evicts_oldest_entry_and_preserves_order() -> TestResult {
    let (queue, consumer) = DeliveryQueue::new(2, 4096, OverflowPolicy::DropOld);
    for payload in [b"one".as_slice(), b"two", b"three"] {
        queue
            .push(routed(payload)?, None)
            .map_err(|_| "delivery refused")?;
    }
    let first = consumer.recv().await.ok_or("missing first")?.into_publish();
    let second = consumer
        .recv()
        .await
        .ok_or("missing second")?
        .into_publish();
    assert_eq!(first.msg.payload, bytes::Bytes::from_static(b"two"));
    assert_eq!(second.msg.payload, bytes::Bytes::from_static(b"three"));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), consumer.recv())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn drop_old_evicts_for_byte_budget_and_rejects_oversized_messages() -> TestResult {
    let large = routed(b"large-payload")?;
    let small = routed(b"tiny")?;
    let large_bytes = super::super::delivery::queued_bytes(&large).ok_or("missing bytes")?;
    let (queue, consumer) = DeliveryQueue::new(10, large_bytes, OverflowPolicy::DropOld);
    queue.push(large, None).map_err(|_| "delivery refused")?;
    queue.push(small, None).map_err(|_| "delivery refused")?;
    let only = consumer.recv().await.ok_or("missing small")?.into_publish();
    assert_eq!(only.msg.payload, bytes::Bytes::from_static(b"tiny"));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), consumer.recv())
            .await
            .is_err()
    );
    queue
        .push(routed(b"tiny")?, None)
        .map_err(|_| "delivery refused")?;
    let oversized = routed(&[0; 128])?;
    assert!(super::super::delivery::queued_bytes(&oversized).ok_or("missing bytes")? > large_bytes);
    assert_eq!(queue.push(oversized, None), Err(DeliveryRefusal::ByteLimit));
    let kept = consumer.recv().await.ok_or("missing kept")?.into_publish();
    assert_eq!(kept.msg.payload, bytes::Bytes::from_static(b"tiny"));
    Ok(())
}

#[tokio::test]
async fn drop_new_and_disconnect_reject_without_evicting() -> TestResult {
    for policy in [OverflowPolicy::DropNew, OverflowPolicy::Disconnect] {
        let (queue, consumer) = DeliveryQueue::new(1, 1024, policy);
        queue
            .push(routed(b"first")?, None)
            .map_err(|_| "delivery refused")?;
        assert_eq!(
            queue.push(routed(b"second")?, None),
            Err(DeliveryRefusal::Full)
        );
        let kept = consumer.recv().await.ok_or("missing kept")?.into_publish();
        assert_eq!(kept.msg.payload, bytes::Bytes::from_static(b"first"));
    }
    Ok(())
}

#[tokio::test]
async fn closed_consumer_refuses_deliveries() -> TestResult {
    let (queue, consumer) = DeliveryQueue::new(1, 1024, OverflowPolicy::DropOld);
    drop(consumer);
    assert_eq!(
        queue.push(routed(b"closed")?, None),
        Err(DeliveryRefusal::Closed)
    );
    Ok(())
}

#[tokio::test]
async fn consumer_wakes_on_push_and_does_not_lose_deliveries() -> TestResult {
    let (queue, consumer) = DeliveryQueue::new(1, 1024, OverflowPolicy::DropNew);
    let task = tokio::spawn(async move {
        consumer
            .recv()
            .await
            .map(|entry| entry.into_publish().msg.payload)
    });
    queue
        .push(routed(b"wake")?, None)
        .map_err(|_| "delivery refused")?;
    let payload = tokio::time::timeout(std::time::Duration::from_secs(1), task).await??;
    assert_eq!(payload, Some(bytes::Bytes::from_static(b"wake")));
    Ok(())
}

#[tokio::test]
async fn connection_handle_uses_policy_queue_when_configured() -> TestResult {
    let (cmd_tx, _cmd_rx) = tokio::sync::mpsc::channel(1);
    let (queue, consumer) = DeliveryQueue::new(2, 4096, OverflowPolicy::DropOld);
    let handle = ConnectionHandle::new(cmd_tx, "receiver".into(), false).with_delivery_queue(queue);
    for payload in [b"one".as_slice(), b"two", b"three"] {
        handle
            .try_deliver(routed(payload)?)
            .map_err(|_| "delivery refused")?;
    }
    let first = consumer.recv().await.ok_or("missing first")?.into_publish();
    let second = consumer
        .recv()
        .await
        .ok_or("missing second")?
        .into_publish();
    assert_eq!(first.msg.payload, bytes::Bytes::from_static(b"two"));
    assert_eq!(second.msg.payload, bytes::Bytes::from_static(b"three"));
    Ok(())
}

#[test]
fn drop_old_counts_evicted_entries() -> TestResult {
    let recorder = crate::metrics::tests::Recorder::default();
    ::metrics::with_local_recorder(&recorder, || {
        let (queue, _consumer) = DeliveryQueue::new(2, 4096, OverflowPolicy::DropOld);
        for payload in [b"one".as_slice(), b"two", b"three"] {
            queue
                .push(routed(payload)?, None)
                .map_err(|_| "delivery refused")?;
        }
        assert_eq!(recorder.count("mqtt_outbound_evicted_total"), 1);
        assert_eq!(recorder.gauge("mqtt_queue_depth"), 2.0);
        Ok(())
    })
}
