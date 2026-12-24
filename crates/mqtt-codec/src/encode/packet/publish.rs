//! Publication flags and acknowledgment fields follow the negotiated dialect.

use mqtt_proto::packet::{PacketId, Publish};
use mqtt_proto::properties::Properties;
use mqtt_proto::qos::QoS;
use mqtt_proto::reason::ReasonCode;

use crate::dialect::ProtocolDialect;
use crate::encode::wire::{WireSink, encode_utf8};
use crate::error::CodecError;

pub(super) fn encode_publish<D: ProtocolDialect, S: WireSink>(
    p: &Publish,
    body: &mut S,
) -> Result<u8, CodecError> {
    let mut flags = 0u8;
    if p.dup {
        flags |= 0x08;
    }
    flags |= p.qos.bits() << 1;
    if p.retain {
        flags |= 0x01;
    }
    encode_utf8(body, p.topic.as_str())?;
    if p.qos != QoS::AtMostOnce
        && let Some(pid) = p.packet_id
    {
        body.put_u16(pid.get());
    }
    D::encode_properties(&p.props, body);
    body.extend_from_slice(&p.payload);
    Ok(flags)
}

pub(super) fn encode_ack<D: ProtocolDialect, S: WireSink>(
    pid: PacketId,
    reason: ReasonCode,
    props: &Properties,
    body: &mut S,
) -> Result<(), CodecError> {
    body.put_u16(pid.get());
    D::encode_ack(reason, props, body);
    Ok(())
}
