//! Packet IDs, outbound send windows, and queued publication acceptance.

use super::*;
use crate::error::SessionError;
use mqtt_proto::qos::QoS;

impl Session {
    /// Check a new publication before allocating an ID or charging held-message budgets.
    pub fn validate_outbound(&self, message: &Message) -> Result<(), SessionError> {
        let publish = Publish::new(message.topic.clone(), message.payload.clone(), message.qos)
            .packet_id(Some(PacketId(1)))
            .retain(message.retain)
            .props(message.properties.clone());
        let size = publish.encoded_len(self.config.protocol_version)?;
        if size as u64 > u64::from(self.config.max_packet_size) {
            return Err(SessionError::PacketTooLarge {
                size,
                max: self.config.max_packet_size,
            });
        }
        Ok(())
    }

    /// Whether accepting this publication fits both held-message budgets.
    #[must_use]
    pub fn can_accept(&self, message: &Message) -> bool {
        let bytes = message.buffered_size();
        self.validate_outbound(message).is_ok() && self.fits_outbound_budget(message, bytes)
    }

    fn fits_outbound_budget(&self, message: &Message, bytes: usize) -> bool {
        bytes <= self.config.max_outbound_bytes
            && ((message.qos == QoS::AtMostOnce
                && self.replay.is_empty()
                && self.send_queue.is_empty())
                || (self.outbound.len().saturating_add(self.send_queue.len())
                    < self.config.max_outbound_entries
                    && self.outbound_bytes.saturating_add(bytes) <= self.config.max_outbound_bytes))
    }

    /// Return the total bytes buffered in held outbound messages.
    #[must_use]
    pub fn buffered_bytes(&self) -> usize {
        self.outbound_bytes
    }

    /// Allocate an unused PacketId (cycle 1-65535, never reuse inflight IDs).
    pub(super) fn alloc_packet_id(&mut self) -> Result<PacketId, SessionError> {
        for _ in 0..u16::MAX {
            let candidate = PacketId(self.next_packet_id);
            self.next_packet_id = if self.next_packet_id == u16::MAX {
                1
            } else {
                self.next_packet_id + 1
            };
            if !self.outbound.contains_key(&candidate) && !self.controls.contains_key(&candidate) {
                return Ok(candidate);
            }
        }
        // All occupied: equivalent to exhausting Receive Maximum.
        Err(SessionError::ReceiveMaximumExceeded {
            quota: self.config.send_quota,
        })
    }

    pub(super) fn handle_send(&mut self, req: Message, now: Instant) -> Vec<Action> {
        let mut actions = Vec::new();
        if self.validate_outbound(&req).is_err() {
            return actions;
        }
        if !self.fits_outbound_budget(&req, req.buffered_size()) {
            actions.push(Action::Close(CloseReason::OutboundQueueFull));
            return actions;
        }
        if req.qos == QoS::AtMostOnce && self.replay.is_empty() && self.send_queue.is_empty() {
            // QoS0 consumes no quota and creates no inflight entry.
            let message = req.clone();
            let mut publish = Publish::new(req.topic, req.payload, req.qos)
                .retain(req.retain)
                .props(req.properties);
            self.assign_outbound_alias(&mut publish);
            actions.push(Action::Send(Packet::Publish(publish)));
            actions.push(Action::Notify(SessionNotice::Published {
                packet_id: None,
                message,
            }));
            return actions;
        }
        // QoS > 0 waits for send credit; when the window is exhausted the message stays queued.
        self.outbound_bytes = self.outbound_bytes.saturating_add(req.buffered_size());
        if self.can_send()
            && self
                .server_capabilities()
                .validate_publish(req.qos, req.retain)
                .is_ok()
        {
            actions.extend(self.enqueue_outbound(req, now));
        } else {
            self.send_queue.push_back(req);
        }
        actions
    }

    /// Allocate an ID, register inflight, and produce a PUBLISH action.
    pub(super) fn enqueue_outbound(&mut self, req: Message, _now: Instant) -> Vec<Action> {
        let mut actions = Vec::new();
        let bytes = req.buffered_size();
        if req.qos == QoS::AtMostOnce {
            let mut publish = Publish::new(req.topic.clone(), req.payload.clone(), req.qos)
                .retain(req.retain)
                .props(req.properties.clone());
            self.assign_outbound_alias(&mut publish);
            self.outbound_bytes = self.outbound_bytes.saturating_sub(bytes);
            return alloc::vec![
                Action::Send(Packet::Publish(publish)),
                Action::Notify(SessionNotice::Published {
                    packet_id: None,
                    message: req
                })
            ];
        }
        let Ok(pid) = self.alloc_packet_id() else {
            self.send_queue.push_front(req);
            actions.push(Action::Notify(SessionNotice::QuotaExhausted));
            return actions;
        };
        let mut publish = Publish::new(req.topic, req.payload, req.qos)
            .packet_id(Some(pid))
            .retain(req.retain)
            .props(req.properties);
        let mut state = StoredOutbound::from_publish(publish.clone());
        state.sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.saturating_add(1);
        self.outbound.insert(
            pid,
            OutboundEntry {
                state: state.clone(),
                bytes,
            },
        );
        self.send_available = self.send_available.saturating_sub(1);
        // Persist before sending so reconnect can resume an unacknowledged exchange.
        actions.push(Action::Persist(PersistRecord::Outbound(state)));
        self.assign_outbound_alias(&mut publish);
        actions.push(Action::Send(Packet::Publish(publish)));
        actions
    }

    pub(super) fn drain_queue(&mut self, actions: &mut Vec<Action>, now: Instant) {
        self.drain_replay(actions, now);
        while self.send_available > 0 && self.replay.is_empty() && self.has_packet_id() {
            if self.send_queue.front().is_some_and(|message| {
                self.validate_outbound(message).is_err()
                    || self
                        .server_capabilities()
                        .validate_publish(message.qos, message.retain)
                        .is_err()
            }) {
                break;
            }
            let Some(req) = self.send_queue.pop_front() else {
                break;
            };
            actions.extend(self.enqueue_outbound(req, now));
        }
    }
}
