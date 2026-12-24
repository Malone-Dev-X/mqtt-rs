//! Rejection decisions do not perform transport or store side effects.

use mqtt_proto::packet::PacketId;
use mqtt_proto::reason::ReasonCode;
use mqtt_session::session::PersistRecord;

pub(in crate::actor) struct RewrittenAck {
    pub(in crate::actor) packet: mqtt_proto::Packet,
    pub(in crate::actor) rejected_inbound: bool,
}

pub(in crate::actor) fn rewrite_rejected_ack(
    retained_rejected: bool,
    packet: mqtt_proto::Packet,
) -> RewrittenAck {
    match (retained_rejected, packet) {
        (true, mqtt_proto::Packet::Puback(mut ack)) => {
            ack.reason = ReasonCode::QuotaExceeded;
            RewrittenAck {
                packet: mqtt_proto::Packet::Puback(ack),
                rejected_inbound: false,
            }
        }
        (true, mqtt_proto::Packet::Pubrec(mut rec)) => {
            rec.reason = ReasonCode::QuotaExceeded;
            RewrittenAck {
                packet: mqtt_proto::Packet::Pubrec(rec),
                rejected_inbound: true,
            }
        }
        (_, packet) => RewrittenAck {
            packet,
            rejected_inbound: false,
        },
    }
}

pub(in crate::actor) fn skip_send_after_rejection(
    retained_rejected: bool,
    packet: &mqtt_proto::Packet,
    pubcomp_pids: &[PacketId],
) -> bool {
    retained_rejected
        && matches!(
            packet,
            mqtt_proto::Packet::Pubcomp(pubcomp)
                if pubcomp_pids.contains(&pubcomp.packet_id)
        )
}

pub(in crate::actor) fn skip_persist_after_rejection(
    retained_rejected: bool,
    record: &PersistRecord,
    pubcomp_pids: &[PacketId],
) -> bool {
    retained_rejected
        && matches!(
            record,
            PersistRecord::ClearInbound(pid) if pubcomp_pids.contains(pid)
        )
}
