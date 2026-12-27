//! CONNECT encoding retains the packet's declared protocol name and level.

use mqtt_proto::ProtocolVersion;
use mqtt_proto::packet::Connect;

use crate::dialect::ProtocolDialect;
use crate::encode::wire::{WireSink, encode_binary, encode_utf8};
use crate::error::CodecError;

pub(super) fn encode_connect<D: ProtocolDialect, S: WireSink>(
    c: &Connect,
    body: &mut S,
) -> Result<(), CodecError> {
    let (name, level) = match c.protocol_version {
        ProtocolVersion::V31 => ("MQIsdp", 3u8),
        ProtocolVersion::V311 => ("MQTT", 4u8),
        ProtocolVersion::V5 => ("MQTT", 5u8),
        _ => {
            return Err(CodecError::Proto(
                mqtt_proto::ProtoError::UnsupportedProtocol {
                    name: "MQTT".into(),
                    level: c.protocol_version as u8,
                },
            ));
        }
    };
    encode_utf8(body, name)?;
    body.put_u8(level);
    let mut flags = 0u8;
    if c.clean_start {
        flags |= 0x02;
    }
    if let Some(w) = &c.will {
        flags |= 0x04;
        flags |= w.qos.bits() << 3;
        if w.retain {
            flags |= 0x20;
        }
    }
    if c.password.is_some() {
        flags |= 0x40;
    }
    if c.username.is_some() {
        flags |= 0x80;
    }
    body.put_u8(flags);
    body.put_u16(c.keep_alive);
    D::encode_properties(&c.props, body);
    encode_utf8(body, &c.client_id)?;
    if let Some(w) = &c.will {
        D::encode_properties(&w.props, body);
        encode_utf8(body, w.topic.as_str())?;
        encode_binary(body, &w.payload)?;
    }
    if let Some(u) = &c.username {
        encode_utf8(body, u)?;
    }
    if let Some(p) = &c.password {
        encode_binary(body, p)?;
    }
    Ok(())
}
