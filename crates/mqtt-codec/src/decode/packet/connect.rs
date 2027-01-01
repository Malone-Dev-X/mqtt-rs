//! CONNECT carries its own version; CONNACK follows the negotiated dialect.

use mqtt_proto::QoS;
use mqtt_proto::error::MalformedErrorDetail;
use mqtt_proto::packet::{Connack, Connect, LastWill};
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::TopicName;
use mqtt_proto::{ProtoError, ProtocolVersion};

use crate::decode::reader::Reader;
use crate::dialect::{ProtocolDialect, decode_properties_for};
use crate::error::CodecError;

pub(super) fn decode_connect(r: &mut Reader) -> Result<Connect, CodecError> {
    let name = r.string()?;
    let level = r.u8()?;
    let version = ProtocolVersion::from_name_and_level(&name, level).map_err(CodecError::Proto)?;
    let flags = r.u8()?;
    if flags & 0x01 != 0 {
        return Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::ConnectReservedFlag,
        )));
    }
    let clean_start = flags & 0x02 != 0;
    let will_flag = flags & 0x04 != 0;
    let will_qos = QoS::from_bits((flags >> 3) & 0b11).map_err(CodecError::Proto)?;
    let will_retain = flags & 0x20 != 0;
    // Without a Will, Will QoS and Will Retain must be zero.
    if !will_flag && (will_qos != QoS::AtMostOnce || will_retain) {
        return Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::ConnectWillFlagsWithoutWill,
        )));
    }
    let password_flag = flags & 0x40 != 0;
    let username_flag = flags & 0x80 != 0;
    // MQTT 3.1/3.1.1 require the User Name Flag when the Password Flag is set;
    // MQTT 5 explicitly allows a password without a user name.
    if password_flag && !username_flag && version != ProtocolVersion::V5 {
        return Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::ConnectPasswordWithoutUsername,
        )));
    }
    let keep_alive = r.u16()?;

    // CONNECT carries its own protocol level: decode its properties with that
    // version, not the codec's configured one. The broker handshake probes the
    // version first, but direct codec users may not.
    let props = decode_properties_for(version, r)?;

    let client_id = r.string()?;
    let will = if will_flag {
        let will_props = decode_properties_for(version, r)?;
        let topic = TopicName::new(&r.string()?).map_err(CodecError::Proto)?;
        let payload = r.binary()?;
        Some(LastWill {
            topic,
            payload,
            qos: will_qos,
            retain: will_retain,
            props: will_props,
        })
    } else {
        None
    };
    let username = if username_flag {
        Some(r.string()?)
    } else {
        None
    };
    let password = if password_flag {
        Some(r.binary()?)
    } else {
        None
    };

    Ok(Connect {
        protocol_version: version,
        client_id,
        clean_start,
        keep_alive,
        username,
        password,
        will,
        props,
    })
}

pub(super) fn decode_connack<D: ProtocolDialect>(r: &mut Reader) -> Result<Connack, CodecError> {
    let ack_flags = r.u8()?;
    // CONNACK flag bit0 = Session Present; bits1-7 reserved (MUST be 0 in v3/v5).
    if ack_flags & 0xFE != 0 {
        return Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::ConnackReservedFlags,
        )));
    }
    let session_present = ack_flags & 0x01 != 0;
    let reason = D::decode_connack_reason(r)?;
    // A non-success CONNACK must not claim a present session.
    if session_present && reason != ReasonCode::Success {
        return Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::ConnackSessionPresentWithError,
        )));
    }
    let props = D::decode_properties(r)?;
    Ok(Connack {
        session_present,
        reason,
        props,
    })
}
