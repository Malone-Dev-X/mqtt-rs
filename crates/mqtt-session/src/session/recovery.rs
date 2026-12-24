//! Connection-scoped flow control and ordered exchange replay.

use super::*;
use mqtt_proto::properties::Properties;

impl Session {
    /// Apply new connection limits and resume exchanges or restart their messages.
    pub fn reconnect(
        &mut self,
        config: SessionConfig,
        session_present: bool,
        now: Instant,
    ) -> Vec<Action> {
        if session_present {
            self.config = config;
        } else {
            // If the broker forgot the session, requeue publishes so this client session can allocate fresh packet IDs.
            let mut pending: Vec<_> = self
                .outbound
                .values()
                .map(|entry| entry.state.clone())
                .collect();
            pending.sort_by_key(|state| state.sequence);
            let queued = core::mem::take(&mut self.send_queue);
            *self = Self::new(config);
            for state in pending {
                self.send_queue.push_back(self.to_delivery(&state.publish));
            }
            self.send_queue.extend(queued);
            self.outbound_bytes = self.send_queue.iter().map(Message::buffered_size).sum();
        }
        self.handle_reconnect(now)
    }

    pub(super) fn initial_quota(&self) -> u16 {
        if self.config.send_quota == 0 {
            u16::MAX
        } else {
            self.config.send_quota
        }
    }

    pub(super) fn handle_reconnect(&mut self, now: Instant) -> Vec<Action> {
        // Control requests are not replayed; their callers end with the old connection.
        self.controls.clear();
        // Topic aliases and send credit are scoped to one connection, even when the session survives.
        self.alias_in.clear();
        self.alias_out.clear();
        self.last_inbound = Some(now);
        self.last_outbound = Some(now);
        self.ping_sent = None;
        self.send_available = self.initial_quota();
        let mut ordered: Vec<_> = self
            .outbound
            .iter()
            .map(|(pid, entry)| (entry.state.sequence, *pid))
            .collect();
        // Hash-map iteration does not preserve the application's original publication order.
        ordered.sort_by_key(|(sequence, pid)| (*sequence, *pid));
        self.replay = ordered.into_iter().map(|(_, pid)| pid).collect();
        let mut actions = Vec::new();
        self.drain_queue(&mut actions, now);
        actions
    }

    pub(super) fn drain_replay(&mut self, actions: &mut Vec<Action>, _now: Instant) {
        // Scan the entire queue: PUBREL is permitted even if an earlier PUBLISH
        // is waiting for credit. PUBLISH order is preserved across each scan.
        let mut blocked = false;
        for _ in 0..self.replay.len() {
            let Some(pid) = self.replay.pop_front() else {
                break;
            };
            let Some(entry) = self.outbound.get_mut(&pid) else {
                continue;
            };
            let is_pubrel = entry.state.phase == OutboundPhase::AwaitingPubcomp;
            if !is_pubrel
                && (blocked
                    || self.send_available == 0
                    || entry
                        .state
                        .publish
                        .encoded_len(self.config.protocol_version)
                        .map_or(true, |size| {
                            size as u64 > u64::from(self.config.max_packet_size)
                        })
                    || self
                        .config
                        .server_capabilities
                        .validate_publish(entry.state.publish.qos, entry.state.publish.retain)
                        .is_err())
            {
                // Keep accepted messages and IDs until a compatible connection, without overtaking them.
                blocked = true;
                self.replay.push_back(pid);
                continue;
            }
            if is_pubrel {
                actions.push(Action::Send(Packet::Pubrel(mqtt_proto::packet::Pubrel {
                    packet_id: pid,
                    reason: mqtt_proto::reason::ReasonCode::Success,
                    props: Properties::new(),
                })));
            } else {
                self.send_available -= 1;
                let mut publish = entry.state.publish.clone();
                publish.dup = true;
                actions.push(Action::Send(Packet::Publish(publish)));
            }
        }
    }
}
