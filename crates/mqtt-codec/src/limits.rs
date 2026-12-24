//! Optional diagnostic fitting; application and authentication content stays intact.

use mqtt_proto::{Packet, Properties, Property, ProtocolVersion};

use crate::{CodecError, encoded_packet_len};

/// Remove optional Reason String/User Properties from diagnostic controls only when needed.
/// Return a typed size error if the remaining mandatory packet still exceeds `max`.
pub fn fit_optional_diagnostics(
    mut packet: Packet,
    version: ProtocolVersion,
    max: u32,
) -> Result<Packet, CodecError> {
    let size = encoded_packet_len(&packet, version)?;
    if size as u64 <= u64::from(max) {
        return Ok(packet);
    }
    let props = match &mut packet {
        Packet::Connack(p) => Some(&mut p.props),
        Packet::Puback(p) => Some(&mut p.props),
        Packet::Pubrec(p) => Some(&mut p.props),
        Packet::Pubrel(p) => Some(&mut p.props),
        Packet::Pubcomp(p) => Some(&mut p.props),
        Packet::Suback(p) => Some(&mut p.props),
        Packet::Unsuback(p) => Some(&mut p.props),
        Packet::Disconnect(p) => Some(&mut p.props),
        Packet::Auth(p) => Some(&mut p.props),
        _ => None,
    };
    if let Some(props) = props {
        *props = props
            .iter()
            .filter(|p| !matches!(p, Property::ReasonString(_) | Property::UserProp(_)))
            .cloned()
            .collect::<Properties>();
    }
    let size = encoded_packet_len(&packet, version)?;
    if size as u64 > u64::from(max) {
        return Err(CodecError::PacketTooLarge { size, max });
    }
    Ok(packet)
}
