//! Publication and acknowledgment body decoding share the negotiated dialect.

use mqtt_proto::error::MalformedErrorDetail;
use mqtt_proto::packet::{PacketId, Puback, Pubcomp, Publish, Pubrec, Pubrel};
use mqtt_proto::properties::Properties;
use mqtt_proto::qos::QoS;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::TopicName;
use mqtt_proto::{PacketKind, ProtoError};

use crate::decode::reader::Reader;
use crate::dialect::ProtocolDialect;
use crate::error::CodecError;

pub(super) fn decode_publish<D: ProtocolDialect>(
    r: &mut Reader,
    flags: u8,
) -> Result<Publish, CodecError> {
    let dup = flags & 0x08 != 0;
    let qos = QoS::from_bits((flags >> 1) & 0b11).map_err(CodecError::Proto)?;
    // The DUP flag must be 0 for QoS 0.
    if dup && qos == QoS::AtMostOnce {
        return Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::PublishDupWithQos0,
        )));
    }
    let retain = flags & 0x01 != 0;
    let topic_raw = r.string()?;
    let packet_id = if qos != QoS::AtMostOnce {
        Some(PacketId::new(r.u16()?).map_err(CodecError::Proto)?)
    } else {
        None
    };
    let props = D::decode_properties(r)?;
    // In v5, PUBLISH with Topic Alias may have an empty topic, filled after alias resolution.
    // session.resolve_inbound_alias requires a mapped alias; empty topics without aliases or in v3 are invalid.
    let has_alias = D::allows_topic_alias(&props);
    let topic = if topic_raw.is_empty() {
        if !has_alias {
            // v3 or v5 without an alias: empty topic is invalid.
            return Err(CodecError::Proto(ProtoError::InvalidTopicLayer(
                String::new(),
            )));
        }
        // v5 with alias: empty placeholder filled by session.resolve_inbound_alias.
        TopicName::from_utf8_unchecked("")
    } else {
        TopicName::new(&topic_raw).map_err(CodecError::Proto)?
    };
    let payload = r.take(r.remaining())?;
    Ok(Publish {
        topic,
        packet_id,
        qos,
        dup,
        retain,
        payload,
        props,
    })
}

/// Intermediate shared acknowledgment fields, assembled into variants by kind.
pub(super) struct AckBody {
    packet_id: PacketId,
    reason: ReasonCode,
    props: Properties,
}

impl AckBody {
    pub(super) fn into_puback(self) -> Puback {
        Puback {
            packet_id: self.packet_id,
            reason: self.reason,
            props: self.props,
        }
    }
    pub(super) fn into_pubrec(self) -> Pubrec {
        Pubrec {
            packet_id: self.packet_id,
            reason: self.reason,
            props: self.props,
        }
    }
    pub(super) fn into_pubrel(self) -> Pubrel {
        Pubrel {
            packet_id: self.packet_id,
            reason: self.reason,
            props: self.props,
        }
    }
    pub(super) fn into_pubcomp(self) -> Pubcomp {
        Pubcomp {
            packet_id: self.packet_id,
            reason: self.reason,
            props: self.props,
        }
    }
}

/// PUBACK/PUBREC/PUBREL/PUBCOMP: packet_id + optional reason (+ optional props, fully consumed).
pub(super) fn decode_ack<D: ProtocolDialect>(
    r: &mut Reader,
    kind: PacketKind,
) -> Result<AckBody, CodecError> {
    let packet_id = PacketId::new(r.u16()?).map_err(CodecError::Proto)?;
    let (reason, props) = D::decode_ack(r, kind)?;
    Ok(AckBody {
        packet_id,
        reason,
        props,
    })
}
