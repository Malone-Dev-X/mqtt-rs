//! MQTT 3.1/3.1.1 wire dialect.

use mqtt_proto::error::MalformedErrorDetail;
use mqtt_proto::packet::{Auth, Connack, Disconnect, SubscribeOptions, Unsuback, UnsubackReason};
use mqtt_proto::properties::Properties;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::TopicFilter;
use mqtt_proto::{PacketKind, ProtoError};

use super::{ProtocolDialect, qos_from_bits};
use crate::decode::reader::Reader;
use crate::encode::wire::WireSink;
use crate::error::CodecError;

/// MQTT 3.1/3.1.1 dialect.
pub(crate) struct V3Dialect;

impl ProtocolDialect for V3Dialect {
    fn decode_properties(_reader: &mut Reader) -> Result<Properties, CodecError> {
        Ok(Properties::new())
    }

    fn encode_properties<S: WireSink>(_props: &Properties, _body: &mut S) {}

    fn decode_connack_reason(reader: &mut Reader) -> Result<ReasonCode, CodecError> {
        let code = reader.u8()?;
        let reason = match code {
            0 => ReasonCode::Success,
            1 => ReasonCode::UnsupportedProtocolVersion,
            2 => ReasonCode::ClientIdNotValid,
            3 => ReasonCode::ServerUnavailable,
            4 => ReasonCode::BadUserNamePassword,
            5 => ReasonCode::NotAuthorized,
            _ => {
                return Err(CodecError::Proto(ProtoError::Malformed(
                    MalformedErrorDetail::ConnackReasonCode,
                )));
            }
        };
        Ok(reason)
    }

    fn encode_connack<S: WireSink>(connack: &Connack, body: &mut S) {
        body.put_u8(u8::from(connack.session_present));
        body.put_u8(connack_v3_code(connack.reason));
    }

    fn decode_ack(
        _reader: &mut Reader,
        _kind: PacketKind,
    ) -> Result<(ReasonCode, Properties), CodecError> {
        Ok((ReasonCode::Success, Properties::new()))
    }

    fn encode_ack<S: WireSink>(_reason: ReasonCode, _props: &Properties, _body: &mut S) {}

    fn decode_subscribe_options(
        opts: u8,
        filter: &TopicFilter,
    ) -> Result<SubscribeOptions, CodecError> {
        if opts & 0b1111_1100 != 0 {
            return Err(CodecError::Proto(ProtoError::Malformed(
                MalformedErrorDetail::SubscribeReservedBits,
            )));
        }
        let options = SubscribeOptions {
            qos: qos_from_bits(opts)?,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
            subscription_id: None,
        };
        options.validate_for(filter).map_err(CodecError::Proto)?;
        Ok(options)
    }

    fn encode_subscribe_options(
        options: &SubscribeOptions,
        _filter: &TopicFilter,
    ) -> Result<u8, CodecError> {
        Ok(options.qos.bits())
    }

    fn validate_sub_reason(code: u8, _kind: PacketKind) -> Result<ReasonCode, CodecError> {
        let reason = ReasonCode::from_u8(code)?;
        if matches!(code, 0x00 | 0x01 | 0x02 | 0x80) {
            Ok(reason)
        } else {
            Err(CodecError::Proto(ProtoError::Malformed(
                MalformedErrorDetail::SubackReasonCodeOutOfRange,
            )))
        }
    }

    fn decode_unsuback_entries(_reader: &mut Reader) -> Result<Vec<UnsubackReason>, CodecError> {
        Ok(Vec::new())
    }

    fn encode_unsuback<S: WireSink>(_unsuback: &Unsuback, _body: &mut S) {}

    fn decode_disconnect(_reader: &mut Reader) -> Result<Disconnect, CodecError> {
        Ok(Disconnect {
            reason: ReasonCode::Success,
            props: Properties::new(),
        })
    }

    fn encode_disconnect<S: WireSink>(_disconnect: &Disconnect, _body: &mut S) {}

    fn decode_auth(_reader: &mut Reader) -> Result<Auth, CodecError> {
        Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::AuthV5Only,
        )))
    }

    fn allows_topic_alias(_props: &Properties) -> bool {
        false
    }
}

fn connack_v3_code(reason: ReasonCode) -> u8 {
    match reason {
        ReasonCode::Success => 0,
        ReasonCode::UnsupportedProtocolVersion => 1,
        ReasonCode::ClientIdNotValid => 2,
        ReasonCode::ServerUnavailable => 3,
        ReasonCode::BadUserNamePassword => 4,
        ReasonCode::NotAuthorized => 5,
        _ => 3,
    }
}
