//! Inbound publication delivery, QoS 2 release, and packet dispatch.

use super::*;
use alloc::vec;
use mqtt_proto::properties::Properties;

#[cfg(test)]
mod tests;

mod qos;

impl Session {
    pub(super) fn handle_inbound(&mut self, packet: Packet, now: Instant) -> Vec<Action> {
        self.last_inbound = Some(now);
        let mut actions = Vec::new();
        match packet {
            Packet::Publish(publish) => actions.extend(self.handle_inbound_publish(publish)),
            Packet::Puback(ack) => self.handle_puback(ack, now, &mut actions),
            Packet::Pubrec(rec) => self.handle_pubrec(rec, now, &mut actions),
            Packet::Pubrel(rel) => {
                let pid = rel.packet_id;
                let removed = self.inbound.remove(&pid);
                let known = removed.is_some();
                let delivered = match removed {
                    Some(entry) => entry.pending.map(|p| self.to_delivery(&p)),
                    None => None,
                };
                if let Some(delivery) = delivered {
                    actions.push(Action::Deliver(delivery));
                }
                if known {
                    // The sender may reuse this packet ID as soon as it receives PUBCOMP.
                    actions.push(Action::Persist(PersistRecord::ClearInbound(pid)));
                }
                // In v5, an unknown PUBREL completes with 0x92; v3 has no reason code.
                let reason =
                    if known || self.config.protocol_version != mqtt_proto::ProtocolVersion::V5 {
                        mqtt_proto::reason::ReasonCode::Success
                    } else {
                        mqtt_proto::reason::ReasonCode::PacketIdNotFound
                    };
                actions.push(Action::Send(Packet::Pubcomp(mqtt_proto::packet::Pubcomp {
                    packet_id: pid,
                    reason,
                    props: Properties::new(),
                })));
            }
            Packet::Pubcomp(comp) => self.handle_pubcomp(comp, now, &mut actions),
            Packet::Pingreq => match self.config.role {
                SessionRole::Server => actions.push(Action::Send(Packet::Pingresp)),
                _ => actions.push(Action::Close(CloseReason::ProtocolError)),
            },
            Packet::Pingresp => match self.config.role {
                SessionRole::Client => self.ping_sent = None,
                _ => actions.push(Action::Close(CloseReason::ProtocolError)),
            },
            // CONNECT is valid only as the first client packet (handled before the session);
            // a second CONNECT or a CONNACK after handshake is a protocol error in both roles.
            Packet::Connect(_) | Packet::Connack(_) => {
                actions.push(Action::Close(CloseReason::ProtocolError));
            }
            // Subscription acknowledgements flow only from server to client.
            Packet::Suback(_) | Packet::Unsuback(_)
                if matches!(self.config.role, SessionRole::Server) =>
            {
                actions.push(Action::Close(CloseReason::ProtocolError));
            }
            // Subscribe requests flow only from client to server.
            Packet::Subscribe(_) | Packet::Unsubscribe(_)
                if matches!(self.config.role, SessionRole::Client) =>
            {
                actions.push(Action::Close(CloseReason::ProtocolError));
            }
            _ => { /* Upper layers handle SUBACK/CONNACK, etc. */ }
        }
        actions
    }

    fn handle_inbound_publish(&mut self, mut publish: Publish) -> Vec<Action> {
        // Resolve v5 Topic Alias: invalid alias is a protocol error (pure state machine, no I/O logs).
        if self.resolve_inbound_alias(&mut publish).is_err() {
            return vec![Action::Close(CloseReason::ProtocolError)];
        }
        qos::handler(publish.qos).handle(self, publish)
    }
}
