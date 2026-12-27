//! Per-packet body dispatch and final property validation.

mod connect;
mod publish;
mod subscriptions;

use mqtt_proto::{Packet, PacketKind, ProtocolVersion};

use super::reader::Reader;
use crate::dialect::{ProtocolDialect, V3Dialect, V5Dialect};
use crate::error::CodecError;
use connect::{decode_connack, decode_connect};
use publish::{decode_ack, decode_publish};
use subscriptions::{decode_suback, decode_subscribe, decode_unsuback, decode_unsubscribe};

pub(super) fn decode_body(
    kind: PacketKind,
    flags: u8,
    r: &mut Reader,
    version: ProtocolVersion,
) -> Result<Packet, CodecError> {
    let packet = match version {
        ProtocolVersion::V5 => decode_body_with::<V5Dialect>(kind, flags, r)?,
        ProtocolVersion::V31 | ProtocolVersion::V311 => {
            decode_body_with::<V3Dialect>(kind, flags, r)?
        }
        _ => {
            return Err(CodecError::Proto(
                mqtt_proto::ProtoError::UnsupportedProtocol {
                    name: "MQTT".into(),
                    level: version as u8,
                },
            ));
        }
    };
    // Validate allowed properties (v5: reject disallowed properties; empty v3 set is a no-op).
    mqtt_proto::properties::validate_packet_properties(&packet).map_err(CodecError::Proto)?;
    Ok(packet)
}

fn decode_body_with<D: ProtocolDialect>(
    kind: PacketKind,
    flags: u8,
    r: &mut Reader,
) -> Result<Packet, CodecError> {
    let packet = match kind {
        PacketKind::Connect => Packet::Connect(decode_connect(r)?),
        PacketKind::Connack => Packet::Connack(decode_connack::<D>(r)?),
        PacketKind::Publish => Packet::Publish(decode_publish::<D>(r, flags)?),
        PacketKind::Puback => Packet::Puback(decode_ack::<D>(r, kind)?.into_puback()),
        PacketKind::Pubrec => Packet::Pubrec(decode_ack::<D>(r, kind)?.into_pubrec()),
        PacketKind::Pubrel => Packet::Pubrel(decode_ack::<D>(r, kind)?.into_pubrel()),
        PacketKind::Pubcomp => Packet::Pubcomp(decode_ack::<D>(r, kind)?.into_pubcomp()),
        PacketKind::Subscribe => Packet::Subscribe(decode_subscribe::<D>(r)?),
        PacketKind::Suback => Packet::Suback(decode_suback::<D>(r)?),
        PacketKind::Unsubscribe => Packet::Unsubscribe(decode_unsubscribe::<D>(r)?),
        PacketKind::Unsuback => Packet::Unsuback(decode_unsuback::<D>(r)?),
        PacketKind::Pingreq => Packet::Pingreq,
        PacketKind::Pingresp => Packet::Pingresp,
        PacketKind::Disconnect => Packet::Disconnect(D::decode_disconnect(r)?),
        PacketKind::Auth => Packet::Auth(D::decode_auth(r)?),
        _ => {
            return Err(CodecError::Proto(mqtt_proto::ProtoError::Malformed(
                mqtt_proto::MalformedErrorDetail::UnknownPacketType,
            )));
        }
    };
    Ok(packet)
}
