//! Unified MQTT packet model.
//!
//! Shared v3/v5 structures: all variants carry `props: Properties` (empty in v3).
//! Types are grouped by packet family in the submodules below and re-exported here.

mod connect;
mod publish;
mod session;
mod subscribe;

pub use connect::{Connack, Connect, LastWill, PacketId};
pub use publish::{Puback, Pubcomp, Publish, Pubrec, Pubrel};
pub use session::{Auth, Disconnect, Message};
pub use subscribe::{
    SubRequest, Suback, SubackEntry, Subscribe, SubscribeOptions, Unsuback, UnsubackReason,
    Unsubscribe,
};

/// Unified packet enum.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Packet {
    /// CONNECT packet.
    Connect(Connect),
    /// CONNACK packet.
    Connack(Connack),
    /// PUBLISH packet.
    Publish(Publish),
    /// PUBACK packet.
    Puback(Puback),
    /// PUBREC packet.
    Pubrec(Pubrec),
    /// PUBREL packet.
    Pubrel(Pubrel),
    /// PUBCOMP packet.
    Pubcomp(Pubcomp),
    /// SUBSCRIBE packet.
    Subscribe(Subscribe),
    /// SUBACK packet.
    Suback(Suback),
    /// UNSUBSCRIBE packet.
    Unsubscribe(Unsubscribe),
    /// UNSUBACK packet.
    Unsuback(Unsuback),
    /// PINGREQ packet.
    Pingreq,
    /// PINGRESP packet.
    Pingresp,
    /// DISCONNECT packet.
    Disconnect(Disconnect),
    /// AUTH packet.
    Auth(Auth),
}

impl Packet {
    /// Corresponding fixed-header packet type, for codec dispatch and flag validation.
    pub fn kind(&self) -> crate::PacketKind {
        match self {
            Packet::Connect(_) => crate::PacketKind::Connect,
            Packet::Connack(_) => crate::PacketKind::Connack,
            Packet::Publish(_) => crate::PacketKind::Publish,
            Packet::Puback(_) => crate::PacketKind::Puback,
            Packet::Pubrec(_) => crate::PacketKind::Pubrec,
            Packet::Pubrel(_) => crate::PacketKind::Pubrel,
            Packet::Pubcomp(_) => crate::PacketKind::Pubcomp,
            Packet::Subscribe(_) => crate::PacketKind::Subscribe,
            Packet::Suback(_) => crate::PacketKind::Suback,
            Packet::Unsubscribe(_) => crate::PacketKind::Unsubscribe,
            Packet::Unsuback(_) => crate::PacketKind::Unsuback,
            Packet::Pingreq => crate::PacketKind::Pingreq,
            Packet::Pingresp => crate::PacketKind::Pingresp,
            Packet::Disconnect(_) => crate::PacketKind::Disconnect,
            Packet::Auth(_) => crate::PacketKind::Auth,
        }
    }
}

#[cfg(test)]
mod tests;
