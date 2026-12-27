//! Connection-scoped control requests share identifiers with outbound publications.

use super::*;
use crate::error::SessionError;

/// The acknowledgment required to release an outbound control request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ControlKind {
    /// SUBSCRIBE control request.
    Subscribe,
    /// UNSUBSCRIBE control request.
    Unsubscribe,
}

impl Session {
    /// Reserve an identifier until the matching ACK or connection reset.
    /// Dropping an application waiter does not complete the protocol exchange.
    ///
    /// # Errors
    /// Returns a quota error when all nonzero identifiers are occupied.
    pub fn reserve_control(&mut self, kind: ControlKind) -> Result<PacketId, SessionError> {
        let id = self.alloc_packet_id()?;
        self.controls.insert(id, kind);
        Ok(id)
    }

    /// Release only the matching control operation and resume queued publications.
    pub fn complete_control(
        &mut self,
        id: PacketId,
        kind: ControlKind,
        now: Instant,
    ) -> Vec<Action> {
        let mut actions = Vec::new();
        if self.controls.get(&id) == Some(&kind) {
            self.controls.remove(&id);
            self.drain_queue(&mut actions, now);
        }
        actions
    }

    pub(super) fn has_packet_id(&self) -> bool {
        self.outbound.len() + self.controls.len() < u16::MAX as usize
    }
}
