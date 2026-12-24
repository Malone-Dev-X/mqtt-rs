#![allow(clippy::unwrap_used)]
use super::*;
use bytes::Bytes;
use mqtt_proto::{Message, QoS, TopicName};

fn message(payload: &[u8]) -> Message {
    Message::new(
        TopicName::new("t").unwrap(),
        Bytes::copy_from_slice(payload),
        QoS::AtMostOnce,
    )
}

fn limits(max_entries: usize, max_bytes: usize, drop_old: bool) -> OfflineLimits {
    OfflineLimits {
        max_entries,
        max_bytes,
        drop_old,
    }
}

#[test]
fn byte_count_tracks_push_pop_and_retain() {
    let mut queue = OfflineQueue::default();
    assert!(queue.push(&message(b"12345"), None, limits(10, 1_000, false)));
    assert!(queue.push(&message(b"678"), None, limits(10, 1_000, false)));
    let expected = message_bytes(&message(b"12345")) + message_bytes(&message(b"678"));
    assert_eq!(queue.bytes(), expected);

    assert!(queue.pop_front().is_some());
    assert_eq!(queue.bytes(), message_bytes(&message(b"678")));

    queue.retain(|_| false);
    assert_eq!(queue.bytes(), 0);
    assert!(queue.is_empty());
}

#[test]
fn drop_old_evicts_oldest_without_recount_drift() {
    let mut queue = OfflineQueue::default();
    for payload in [b"aaaa", b"bbbb", b"cccc"] {
        assert!(queue.push(&message(payload), None, limits(2, 1_000, true)));
    }

    assert_eq!(queue.len(), 2);
    assert_eq!(
        queue.bytes(),
        message_bytes(&message(b"bbbb")) + message_bytes(&message(b"cccc"))
    );
    assert_eq!(
        queue.front().unwrap().message.payload.as_ref(),
        &b"bbbb"[..]
    );
}

#[test]
fn push_rejected_when_message_exceeds_byte_budget() {
    let mut queue = OfflineQueue::default();

    assert!(!queue.push(&message(&[0; 32]), None, limits(10, 16, true)));

    assert!(queue.is_empty());
    assert_eq!(queue.bytes(), 0);
}
