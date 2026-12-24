use mqtt_proto::Packet;
use mqtt_proto::QoS;
use mqtt_proto::packet::{Puback, Publish, Pubrec};
use mqtt_proto::properties::Properties;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::TopicName;
use mqtt_session::session::{Action, PersistRecord};

use crate::actor::actions::{
    RetainedBatch, rewrite_rejected_ack, skip_persist_after_rejection, skip_send_after_rejection,
};

fn puback(pid: u16) -> Packet {
    Packet::Puback(Puback {
        packet_id: mqtt_proto::PacketId(pid),
        reason: ReasonCode::Success,
        props: Properties::new(),
    })
}

fn pubrec(pid: u16) -> Packet {
    Packet::Pubrec(Pubrec {
        packet_id: mqtt_proto::PacketId(pid),
        reason: ReasonCode::Success,
        props: Properties::new(),
    })
}

fn pubcomp(pid: u16) -> Packet {
    Packet::Pubcomp(mqtt_proto::packet::Pubcomp {
        packet_id: mqtt_proto::PacketId(pid),
        reason: ReasonCode::Success,
        props: Properties::new(),
    })
}

#[test]
fn retained_batch_extracts_delivery_and_pubcomp_identity() {
    let publish = Publish::new(
        TopicName::from_utf8_unchecked("retained/topic"),
        bytes::Bytes::from_static(b"x"),
        QoS::AtLeastOnce,
    );
    let actions = vec![
        Action::Deliver(mqtt_proto::Message::new(
            publish.topic.clone(),
            publish.payload.clone(),
            publish.qos,
        )),
        Action::Send(pubcomp(7)),
    ];
    let batch = RetainedBatch::new(&actions);
    assert!(batch.deliver_present);
    assert_eq!(batch.pubcomp_pids, vec![mqtt_proto::PacketId(7)]);

    let inbound_only = vec![Action::Persist(PersistRecord::Inbound(
        mqtt_proto::PacketId(1),
        publish,
    ))];
    let batch = RetainedBatch::new(&inbound_only);
    assert!(!batch.deliver_present);
    assert!(batch.pubcomp_pids.is_empty());
}

#[test]
fn retained_rejection_rewrites_only_negative_acknowledgements() {
    let rewritten = rewrite_rejected_ack(true, puback(1));
    assert!(!rewritten.rejected_inbound);
    assert!(matches!(
        rewritten.packet,
        Packet::Puback(ack) if ack.reason == ReasonCode::QuotaExceeded
    ));

    let rewritten = rewrite_rejected_ack(true, pubrec(2));
    assert!(rewritten.rejected_inbound);
    assert!(matches!(
        rewritten.packet,
        Packet::Pubrec(rec) if rec.reason == ReasonCode::QuotaExceeded
    ));

    let unchanged = rewrite_rejected_ack(false, pubrec(3));
    assert!(!unchanged.rejected_inbound);
    assert!(matches!(
        unchanged.packet,
        Packet::Pubrec(rec) if rec.reason == ReasonCode::Success
    ));
    assert!(matches!(
        rewrite_rejected_ack(true, Packet::Pingreq).packet,
        Packet::Pingreq
    ));
}

#[test]
fn retained_rejection_skips_matching_rollback_actions() {
    let pubcomp_pids = [mqtt_proto::PacketId(9)];
    assert!(skip_send_after_rejection(true, &pubcomp(9), &pubcomp_pids));
    assert!(!skip_send_after_rejection(
        true,
        &pubcomp(10),
        &pubcomp_pids
    ));
    assert!(!skip_send_after_rejection(
        false,
        &pubcomp(9),
        &pubcomp_pids
    ));
    assert!(!skip_send_after_rejection(true, &puback(9), &pubcomp_pids));

    let clear = PersistRecord::ClearInbound(mqtt_proto::PacketId(9));
    assert!(skip_persist_after_rejection(true, &clear, &pubcomp_pids));
    assert!(!skip_persist_after_rejection(false, &clear, &pubcomp_pids));
    let other = PersistRecord::ClearInbound(mqtt_proto::PacketId(10));
    assert!(!skip_persist_after_rejection(true, &other, &pubcomp_pids));
}
