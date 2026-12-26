//! Complete subscription changes on matching acknowledgments; drop state with the connection.

use std::collections::HashMap;
use std::time::Duration;

use mqtt_proto::error::{MalformedErrorDetail, ProtoError, ProtocolErrorDetail};
use mqtt_proto::packet::{PacketId, Suback, Unsuback};
use mqtt_proto::{ProtocolVersion, ReasonCode, SubscribeOptions, TopicFilter};
use mqtt_session::session::{ControlKind, Session};
use tokio::sync::oneshot;

use crate::error::ClientError;

pub(super) const SUBACK_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const UNSUBACK_TIMEOUT: Duration = Duration::from_secs(10);
type Reply = oneshot::Sender<Result<(), ClientError>>;

#[cfg(test)]
mod tests;

/// Filter metadata kept until the matching acknowledgment completes.
pub(super) enum PendingAction {
    Subscribe {
        filter: TopicFilter,
        options: SubscribeOptions,
    },
    Unsubscribe {
        filter: TopicFilter,
    },
}

pub(super) struct Completion {
    pub(super) reply: Option<Reply>,
    pub(super) result: Result<(), ClientError>,
    pub(super) action: Option<PendingAction>,
}

struct PendingEntry {
    kind: ControlKind,
    reply: Option<Reply>,
    action: Option<PendingAction>,
}

#[derive(Default)]
pub(super) struct PendingSubscriptions {
    replies: HashMap<PacketId, PendingEntry>,
}

impl PendingSubscriptions {
    pub(super) fn register(
        &mut self,
        session: &mut Session,
        filter: TopicFilter,
        options: SubscribeOptions,
        reply: Reply,
    ) -> Option<PacketId> {
        self.register_kind(
            session,
            ControlKind::Subscribe,
            Some(reply),
            Some(PendingAction::Subscribe { filter, options }),
        )
    }

    pub(super) fn register_restore(
        &mut self,
        session: &mut Session,
        filter: TopicFilter,
        options: SubscribeOptions,
    ) -> Option<PacketId> {
        self.register_kind(
            session,
            ControlKind::Subscribe,
            None,
            Some(PendingAction::Subscribe { filter, options }),
        )
    }

    pub(super) fn register_unsubscribe(
        &mut self,
        session: &mut Session,
        filter: TopicFilter,
        reply: Reply,
    ) -> Option<PacketId> {
        self.register_kind(
            session,
            ControlKind::Unsubscribe,
            Some(reply),
            Some(PendingAction::Unsubscribe { filter }),
        )
    }

    fn register_kind(
        &mut self,
        session: &mut Session,
        kind: ControlKind,
        reply: Option<Reply>,
        action: Option<PendingAction>,
    ) -> Option<PacketId> {
        self.prune();
        if reply.as_ref().is_some_and(|reply| reply.is_closed()) {
            return None;
        }
        let id = session.reserve_control(kind).ok();
        if let Some(id) = id {
            self.replies.insert(
                id,
                PendingEntry {
                    kind,
                    reply,
                    action,
                },
            );
        } else if let Some(reply) = reply {
            let _ = reply.send(Err(ProtoError::ProtocolError(
                ProtocolErrorDetail::NoSubscriptionPacketId,
            )
            .into()));
        }
        id
    }

    pub(super) fn complete(&mut self, ack: Suback) -> Option<Completion> {
        let entry = self.take(ack.packet_id, ControlKind::Subscribe)?;
        let result = match ack.entries.as_slice() {
            [entry] => match entry.reason {
                ReasonCode::Success | ReasonCode::GrantedQoS1 | ReasonCode::GrantedQoS2 => Ok(()),
                reason => Err(ClientError::SubscriptionRejected { reason }),
            },
            _ => Err(ProtoError::Malformed(MalformedErrorDetail::SubackEntryCountMismatch).into()),
        };
        Some(Completion {
            reply: entry.reply,
            result,
            action: entry.action,
        })
    }

    pub(super) fn fail(&mut self, id: PacketId, error: ClientError) {
        if let Some(entry) = self.replies.remove(&id)
            && let Some(reply) = entry.reply
        {
            let _ = reply.send(Err(error));
        }
    }

    pub(super) fn prune(&mut self) {
        self.replies
            .retain(|_, entry| entry.reply.as_ref().is_none_or(|reply| !reply.is_closed()));
    }

    pub(super) fn complete_unsubscribe(
        &mut self,
        ack: Unsuback,
        version: ProtocolVersion,
    ) -> Option<Completion> {
        let entry = self.take(ack.packet_id, ControlKind::Unsubscribe)?;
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
        Some(Completion {
            reply: entry.reply,
            result,
            action: entry.action,
        })
    }

    fn take(&mut self, id: PacketId, kind: ControlKind) -> Option<PendingEntry> {
        // Packet identifiers are shared, but a SUBACK must never complete an UNSUBSCRIBE.
        if self.replies.get(&id)?.kind != kind {
            return None;
        }
        self.replies.remove(&id)
    }
}
