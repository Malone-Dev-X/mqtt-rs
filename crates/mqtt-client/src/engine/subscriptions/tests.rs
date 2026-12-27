#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use mqtt_proto::QoS;
use mqtt_session::session::{ControlKind, Session, SessionConfig, SessionRole};

#[test]
fn cancelled_waiter_keeps_identifier_until_late_suback() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    let mut subscriptions = PendingSubscriptions::default();
    let (reply, receiver) = oneshot::channel();
    let id = PacketId(1);
    assert_eq!(
        subscriptions.register(
            &mut session,
            TopicFilter::new("a/+").unwrap(),
            SubscribeOptions::new(QoS::AtLeastOnce),
            reply
        ),
        Some(id)
    );
    drop(receiver);
    subscriptions.prune();
    for _ in 1..u16::MAX {
        assert!(session.reserve_control(ControlKind::Unsubscribe).is_ok());
    }
    assert!(session.reserve_control(ControlKind::Subscribe).is_err());
    session.complete_control(id, ControlKind::Subscribe, std::time::Instant::now());
    assert_eq!(
        session.reserve_control(ControlKind::Subscribe).ok(),
        Some(id)
    );
}
