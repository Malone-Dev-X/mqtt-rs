use super::*;
use mqtt_proto::packet::{Puback, Pubcomp, Pubrec};

fn message(qos: QoS) -> Message {
    Message::new(
        TopicName::new("recover").unwrap(),
        bytes::Bytes::from_static(b"data"),
        qos,
    )
}

fn published_ids(actions: &[Action]) -> Vec<u16> {
    actions
        .iter()
        .filter_map(|a| match a {
            Action::Send(Packet::Publish(p)) => Some(p.packet_id.unwrap().0),
            _ => None,
        })
        .collect()
}

fn pubrec(id: u16) -> Event {
    Event::Inbound(Packet::Pubrec(Pubrec {
        packet_id: PacketId(id),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
}

#[test]
fn reconnect_waits_for_window_and_replays_before_new_messages() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client).send_quota(3));
    let now = base();
    for _ in 0..3 {
        s.handle(Event::Send(message(QoS::AtLeastOnce)), now);
    }
    s.config.send_quota = 1;
    let actions = s.handle(Event::Reconnect, now);
    assert_eq!(published_ids(&actions), vec![1]);
    assert_eq!(s.outbound_inflight(), 3);
    assert!(
        s.handle(Event::Send(message(QoS::AtLeastOnce)), now)
            .is_empty()
    );
    for (ack, next) in [(1, 2), (2, 3), (3, 4)] {
        let actions = s.handle(
            Event::Inbound(Packet::Puback(Puback {
                packet_id: PacketId(ack),
                reason: ReasonCode::Success,
                props: Properties::new(),
            })),
            now,
        );
        assert_eq!(published_ids(&actions), vec![next]);
    }
}

#[test]
fn reconnect_preserves_send_order_across_packet_id_wraparound() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    s.next_packet_id = u16::MAX;
    let now = base();
    for _ in 0..3 {
        s.handle(Event::Send(message(QoS::AtLeastOnce)), now);
    }
    assert_eq!(
        published_ids(&s.handle(Event::Reconnect, now)),
        vec![65535, 1, 2]
    );
}

#[test]
fn reconnect_sends_pubrel_after_publish_consumes_all_quota() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client).send_quota(3));
    let now = base();
    s.handle(Event::Send(message(QoS::AtLeastOnce)), now);
    s.handle(Event::Send(message(QoS::AtLeastOnce)), now);
    s.handle(Event::Send(message(QoS::ExactlyOnce)), now);
    s.handle(pubrec(3), now);
    s.config.send_quota = 1;
    let actions = s.handle(Event::Reconnect, now);
    assert_eq!(published_ids(&actions), vec![1]);
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Pubrel(p)) if p.packet_id == PacketId(3)))
    );
}

#[test]
fn resumed_pubcomp_cannot_raise_quota_above_initial_window() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client).send_quota(1));
    let now = base();
    s.handle(Event::Send(message(QoS::ExactlyOnce)), now);
    s.handle(pubrec(1), now);
    s.handle(Event::Reconnect, now);
    s.handle(
        Event::Inbound(Packet::Pubcomp(Pubcomp {
            packet_id: PacketId(1),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert_eq!(
        s.send_available, 1,
        "PUBREL did not consume a new PUBLISH credit"
    );
}

#[test]
fn replay_waiting_for_quota_is_not_sent_by_timeout_tick() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client).send_quota(2));
    let now = base();
    for _ in 0..2 {
        s.handle(Event::Send(message(QoS::AtLeastOnce)), now);
    }
    s.config.send_quota = 1;
    s.handle(Event::Reconnect, now);
    let actions = s.handle(Event::Tick, now + Duration::from_secs(60));
    assert!(published_ids(&actions).is_empty());
}
