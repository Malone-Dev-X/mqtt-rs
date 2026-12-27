//! Stored publication exchanges shared by sessions and storage backends.

use super::*;
use mqtt_proto::QoS;

/// Acknowledgment still required to complete an outbound publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OutboundPhase {
    /// QoS 1 awaiting PUBACK.
    AwaitingPuback,
    /// QoS 2 awaiting PUBREC.
    AwaitingPubrec,
    /// QoS 2 awaiting PUBCOMP.
    AwaitingPubcomp,
}

/// Original publication, handshake stage, and original send order.
#[derive(Debug, Clone)]
pub struct StoredOutbound {
    /// Original publication.
    pub publish: Publish,
    /// Acknowledgment phase to resume.
    pub phase: OutboundPhase,
    /// Original send order.
    pub sequence: u64,
}

impl StoredOutbound {
    /// Interpret a legacy PUBLISH-only record; its original send order is unknown.
    #[must_use]
    pub fn from_publish(publish: Publish) -> Self {
        let phase = if publish.qos == QoS::ExactlyOnce {
            OutboundPhase::AwaitingPubrec
        } else {
            OutboundPhase::AwaitingPuback
        };
        let sequence = u64::from(publish.packet_id.map_or(0, |id| id.0));
        Self {
            publish,
            phase,
            sequence,
        }
    }
}

/// Storage operations are directional because peers allocate packet IDs independently.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum PersistRecord {
    /// Persist an outbound exchange.
    Outbound(StoredOutbound),
    /// Persist an inbound QoS 2 publication.
    Inbound(PacketId, Publish),
    /// Delete an outbound exchange.
    ClearOutbound(PacketId),
    /// Delete an inbound QoS 2 publication.
    ClearInbound(PacketId),
}

impl Session {
    /// Restore an outbound exchange before reconnect replay.
    pub fn restore_outbound(
        &mut self,
        mut state: StoredOutbound,
        _now: Instant,
    ) -> Result<(), crate::error::SessionError> {
        let Some(pid) = state.publish.packet_id else {
            return Ok(());
        };
        if state.publish.qos == QoS::AtMostOnce {
            return Ok(());
        }
        state.publish.props = state
            .publish
            .props
            .iter()
            .filter(|p| p.id() != mqtt_proto::properties::PropertyId::TopicAlias)
            .cloned()
            .collect();
        self.next_sequence = self.next_sequence.max(state.sequence.saturating_add(1));
        let bytes = state.publish.buffered_size();
        let previous_bytes = self.outbound.get(&pid).map_or(0, |entry| entry.bytes);
        let new_entry = usize::from(!self.outbound.contains_key(&pid));
        if self
            .outbound
            .len()
            .saturating_add(self.send_queue.len())
            .saturating_add(new_entry)
            > self.config.max_outbound_entries
            || self
                .outbound_bytes
                .saturating_sub(previous_bytes)
                .saturating_add(bytes)
                > self.config.max_outbound_bytes
        {
            return Err(crate::error::SessionError::OutboundQueueFull);
        }
        if let Some(previous) = self.outbound.insert(pid, OutboundEntry { state, bytes }) {
            self.outbound_bytes = self.outbound_bytes.saturating_sub(previous.bytes);
        }
        self.outbound_bytes = self.outbound_bytes.saturating_add(bytes);
        Ok(())
    }

    /// Restore pending inbound QoS 2 without delivering it.
    pub fn restore_inbound(&mut self, publish: Publish) {
        if publish.qos == QoS::ExactlyOnce
            && let Some(pid) = publish.packet_id
        {
            self.inbound.insert(
                pid,
                InboundEntry {
                    pending: Some(publish),
                },
            );
        }
    }
}
