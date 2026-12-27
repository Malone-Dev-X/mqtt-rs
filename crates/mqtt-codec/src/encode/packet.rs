//! Per-packet body dispatch with one negotiated-dialect selection.

mod auth;
mod connect;
mod publish;
mod subscriptions;

use mqtt_proto::QoS;
use mqtt_proto::{Packet, PacketKind, ProtocolVersion};

use crate::dialect::{ProtocolDialect, V3Dialect, V5Dialect};
use crate::encode::wire::WireSink;
use crate::error::CodecError;
use auth::encode_auth;
use connect::encode_connect;
use publish::{encode_ack, encode_publish};
use subscriptions::{encode_suback, encode_subscribe, encode_unsuback, encode_unsubscribe};

/// Encode the body, returning (packet type, fixed-header flags).
pub(super) fn encode_body<S: WireSink>(
    packet: &Packet,
    version: ProtocolVersion,
    body: &mut S,
) -> Result<(PacketKind, u8), CodecError> {
    match version {
        ProtocolVersion::V5 => encode_body_with::<V5Dialect, S>(packet, body),
        ProtocolVersion::V31 | ProtocolVersion::V311 => {
            encode_body_with::<V3Dialect, S>(packet, body)
        }
        _ => Err(CodecError::Proto(
            mqtt_proto::ProtoError::UnsupportedProtocol {
                name: "MQTT".into(),
                level: version as u8,
            },
        )),
    }
}

fn encode_body_with<D: ProtocolDialect, S: WireSink>(
    packet: &Packet,
    body: &mut S,
) -> Result<(PacketKind, u8), CodecError> {
    match packet {
        Packet::Connect(c) => {
            encode_connect::<D, S>(c, body)?;
            Ok((PacketKind::Connect, 0))
        }
        Packet::Connack(c) => {
            D::encode_connack(c, body);
            Ok((PacketKind::Connack, 0))
        }
        Packet::Publish(p) => {
            // Fidelity: QoS>0 PUBLISH requires a nonzero Packet Id.
            // Reject missing IDs as malformed instead of silently emitting invalid wire frames.
            if p.qos != QoS::AtMostOnce && p.packet_id.is_none() {
                return Err(CodecError::Proto(mqtt_proto::error::ProtoError::Malformed(
                    mqtt_proto::MalformedErrorDetail::PublishPacketIdRequired,
                )));
            }
            let flags = encode_publish::<D, S>(p, body)?;
            Ok((PacketKind::Publish, flags))
        }
        Packet::Puback(a) => {
            encode_ack::<D, S>(a.packet_id, a.reason, &a.props, body)?;
            Ok((PacketKind::Puback, 0))
        }
        Packet::Pubrec(a) => {
            encode_ack::<D, S>(a.packet_id, a.reason, &a.props, body)?;
            Ok((PacketKind::Pubrec, 0))
        }
        Packet::Pubrel(a) => {
            encode_ack::<D, S>(a.packet_id, a.reason, &a.props, body)?;
            Ok((PacketKind::Pubrel, 0b0010))
        }
        Packet::Pubcomp(a) => {
            encode_ack::<D, S>(a.packet_id, a.reason, &a.props, body)?;
            Ok((PacketKind::Pubcomp, 0))
        }
        Packet::Subscribe(s) => {
            encode_subscribe::<D, S>(s, body)?;
            Ok((PacketKind::Subscribe, 0b0010))
        }
        Packet::Suback(s) => {
            encode_suback::<D, S>(s, body)?;
            Ok((PacketKind::Suback, 0))
        }
        Packet::Unsubscribe(u) => {
            encode_unsubscribe::<D, S>(u, body)?;
            Ok((PacketKind::Unsubscribe, 0b0010))
        }
        Packet::Unsuback(u) => {
            encode_unsuback::<D, S>(u, body)?;
            Ok((PacketKind::Unsuback, 0))
        }
        Packet::Pingreq => Ok((PacketKind::Pingreq, 0)),
        Packet::Pingresp => Ok((PacketKind::Pingresp, 0)),
        Packet::Disconnect(d) => {
            D::encode_disconnect(d, body);
            Ok((PacketKind::Disconnect, 0))
        }
        Packet::Auth(a) => {
            encode_auth(a, body)?;
            Ok((PacketKind::Auth, 0))
        }
        _ => Err(CodecError::Proto(mqtt_proto::ProtoError::Malformed(
            mqtt_proto::MalformedErrorDetail::UnknownPacketType,
        ))),
    }
}
