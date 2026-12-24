//! Complete subscription changes on matching acknowledgments; drop state with the connection.

use std::collections::HashMap;
use std::time::Duration;

use mqtt_proto::error::{MalformedErrorDetail, ProtoError, ProtocolErrorDetail};
use mqtt_proto::packet::{PacketId, Suback, Unsuback};
use mqtt_proto::{ProtocolVersion, ReasonCode};
use mqtt_session::session::{ControlKind, Session};
use tokio::sync::oneshot;

use crate::error::ClientError;

pub(super) const SUBACK_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const UNSUBACK_TIMEOUT: Duration = Duration::from_secs(10);
type Reply = oneshot::Sender<Result<(), ClientError>>;

#[cfg(test)]
mod tests;

#[derive(Default)]
pub(super) struct PendingSubscriptions {
    replies: HashMap<PacketId, (ControlKind, Reply)>,
}

impl PendingSubscriptions {
    pub(super) fn register(&mut self, session: &mut Session, reply: Reply) -> Option<PacketId> {
        self.register_kind(session, ControlKind::Subscribe, reply)
    }

    pub(super) fn register_unsubscribe(
        &mut self,
        session: &mut Session,
        reply: Reply,
    ) -> Option<PacketId> {
        self.register_kind(session, ControlKind::Unsubscribe, reply)
    }

    fn register_kind(
        &mut self,
        session: &mut Session,
        kind: ControlKind,
        reply: Reply,
    ) -> Option<PacketId> {
        self.prune();
        if reply.is_closed() {
            return None;
        }
        let id = session.reserve_control(kind).ok();
        if let Some(id) = id {
            self.replies.insert(id, (kind, reply));
        } else {
            let _ = reply.send(Err(ProtoError::ProtocolError(
                ProtocolErrorDetail::NoSubscriptionPacketId,
            )
            .into()));
        }
        id
    }

    pub(super) fn complete(&mut self, ack: Suback) {
        let Some(reply) = self.take(ack.packet_id, ControlKind::Subscribe) else {
            return;
        };
        let result = match ack.entries.as_slice() {
            [entry] => match entry.reason {
                ReasonCode::Success | ReasonCode::GrantedQoS1 | ReasonCode::GrantedQoS2 => Ok(()),
                reason => Err(ClientError::SubscriptionRejected { reason }),
            },
            _ => Err(ProtoError::Malformed(MalformedErrorDetail::SubackEntryCountMismatch).into()),
        };
        let _ = reply.send(result);
    }

    pub(super) fn fail(&mut self, id: PacketId, error: ClientError) {
        if let Some((_, reply)) = self.replies.remove(&id) {
            let _ = reply.send(Err(error));
        }
    }

    pub(super) fn prune(&mut self) {
        self.replies.retain(|_, (_, reply)| !reply.is_closed());
    }

    pub(super) fn complete_unsubscribe(&mut self, ack: Unsuback, version: ProtocolVersion) {
        let Some(reply) = self.take(ack.packet_id, ControlKind::Unsubscribe) else {
            return;
        };
        let result = match ack.entries.as_slice() {
            [] if version != ProtocolVersion::V5 => Ok(()),
            [entry] if version == ProtocolVersion::V5 => match entry.reason {
                ReasonCode::Success | ReasonCode::NoSubscriptionExisted => Ok(()),
                reason => Err(ClientError::UnsubscriptionRejected { reason }),
            },
            _ => {
                Err(ProtoError::Malformed(MalformedErrorDetail::UnsubackEntryCountMismatch).into())
            }
        };
        let _ = reply.send(result);
    }

    fn take(&mut self, id: PacketId, kind: ControlKind) -> Option<Reply> {
        // Packet identifiers are shared, but a SUBACK must never complete an UNSUBSCRIBE.
        if self.replies.get(&id)?.0 != kind {
            return None;
        }
        self.replies.remove(&id).map(|(_, reply)| reply)
    }
}
