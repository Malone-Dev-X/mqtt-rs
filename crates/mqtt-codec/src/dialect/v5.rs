//! MQTT 5.0 wire dialect.

use bytes::Bytes;

use mqtt_proto::error::MalformedErrorDetail;
use mqtt_proto::packet::{Auth, Connack, Disconnect, SubscribeOptions, Unsuback, UnsubackReason};
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::TopicFilter;
use mqtt_proto::{PacketKind, ProtoError};

use super::{ProtocolDialect, qos_from_bits};
use crate::decode::properties::decode_properties;
use crate::decode::reader::Reader;
use crate::encode::properties::encode_properties;
use crate::encode::wire::WireSink;
use crate::error::CodecError;

/// MQTT 5.0 dialect.
pub(crate) struct V5Dialect;

impl ProtocolDialect for V5Dialect {
    fn decode_properties(reader: &mut Reader) -> Result<Properties, CodecError> {
        decode_properties(reader)
    }

    fn encode_properties<S: WireSink>(props: &Properties, body: &mut S) {
        encode_properties(props, body);
    }

    fn decode_connack_reason(reader: &mut Reader) -> Result<ReasonCode, CodecError> {
        let reason = ReasonCode::from_u8(reader.u8()?)?;
        reason
            .validate_for(PacketKind::Connack)
            .map_err(CodecError::Proto)?;
        Ok(reason)
    }

    fn encode_connack<S: WireSink>(connack: &Connack, body: &mut S) {
        body.put_u8(u8::from(connack.session_present));
        body.put_u8(connack.reason as u8);
        encode_properties(&connack.props, body);
    }

    fn decode_ack(
        reader: &mut Reader,
        kind: PacketKind,
    ) -> Result<(ReasonCode, Properties), CodecError> {
        if reader.remaining() == 0 {
            return Ok((ReasonCode::Success, Properties::new()));
        }
        let reason = ReasonCode::from_u8(reader.u8()?)?;
        reason.validate_for(kind).map_err(CodecError::Proto)?;
        let props = if reader.remaining() > 0 {
            decode_properties(reader)?
        } else {
            Properties::new()
        };
        Ok((reason, props))
    }

    fn encode_ack<S: WireSink>(reason: ReasonCode, props: &Properties, body: &mut S) {
        let code = reason as u8;
        let has_props = !props.is_empty();
        // Encode reason only if nonzero or properties exist (minimal encoding).
        if code != 0 || has_props {
            body.put_u8(code);
            if has_props {
                encode_properties(props, body);
            }
        }
    }

    fn decode_subscribe_options(
        opts: u8,
        filter: &TopicFilter,
    ) -> Result<SubscribeOptions, CodecError> {
        if opts & 0b1100_0000 != 0 {
            return Err(CodecError::Proto(ProtoError::Malformed(
                MalformedErrorDetail::SubscribeReservedBits,
            )));
        }
        let options = SubscribeOptions {
            qos: qos_from_bits(opts)?,
            no_local: opts & 0x04 != 0,
            retain_as_published: opts & 0x08 != 0,
            retain_handling: (opts >> 4) & 0b11,
            subscription_id: None,
        };
        options.validate_for(filter).map_err(CodecError::Proto)?;
        Ok(options)
    }

    fn encode_subscribe_options(
        options: &SubscribeOptions,
        filter: &TopicFilter,
    ) -> Result<u8, CodecError> {
        options.validate_for(filter).map_err(CodecError::Proto)?;
        let mut opts = options.qos.bits();
        if options.no_local {
            opts |= 0x04;
        }
        if options.retain_as_published {
            opts |= 0x08;
        }
        opts |= options.retain_handling << 4;
        Ok(opts)
    }

    fn validate_sub_reason(code: u8, kind: PacketKind) -> Result<ReasonCode, CodecError> {
        let reason = ReasonCode::from_u8(code)?;
        reason.validate_for(kind).map_err(CodecError::Proto)?;
        Ok(reason)
    }

    fn decode_unsuback_entries(reader: &mut Reader) -> Result<Vec<UnsubackReason>, CodecError> {
        let mut entries = Vec::new();
        while reader.remaining() > 0 {
            entries.push(UnsubackReason {
                reason: V5Dialect::validate_sub_reason(reader.u8()?, PacketKind::Unsuback)?,
            });
        }
        if entries.is_empty() {
            return Err(CodecError::Proto(ProtoError::Malformed(
                MalformedErrorDetail::EmptySubscriptionPayload,
            )));
        }
        Ok(entries)
    }

    fn encode_unsuback<S: WireSink>(unsuback: &Unsuback, body: &mut S) {
        encode_properties(&unsuback.props, body);
        for entry in &unsuback.entries {
            body.put_u8(entry.reason as u8);
        }
    }

    fn decode_disconnect(reader: &mut Reader) -> Result<Disconnect, CodecError> {
        if reader.remaining() == 0 {
            return Ok(Disconnect {
                reason: ReasonCode::Success,
                props: Properties::new(),
            });
        }
        let reason = ReasonCode::from_u8(reader.u8()?)?;
        reason
            .validate_for(PacketKind::Disconnect)
            .map_err(CodecError::Proto)?;
        let props = if reader.remaining() > 0 {
            decode_properties(reader)?
        } else {
            Properties::new()
        };
        Ok(Disconnect { reason, props })
    }

    fn encode_disconnect<S: WireSink>(disconnect: &Disconnect, body: &mut S) {
        if disconnect.reason != ReasonCode::Success || !disconnect.props.is_empty() {
            body.put_u8(disconnect.reason as u8);
            if !disconnect.props.is_empty() {
                encode_properties(&disconnect.props, body);
            }
        }
    }

    fn decode_auth(reader: &mut Reader) -> Result<Auth, CodecError> {
        let reason = if reader.remaining() > 0 {
            let reason = ReasonCode::from_u8(reader.u8()?)?;
            reason
                .validate_for(PacketKind::Auth)
                .map_err(CodecError::Proto)?;
            reason
        } else {
            ReasonCode::Success
        };
        let props = if reader.remaining() > 0 {
            decode_properties(reader)?
        } else {
            Properties::new()
        };
        // AUTH has no payload; the convenience field mirrors its property.
        let data = match props.get(PropertyId::AuthenticationData) {
            Some(Property::AuthenticationData(data)) => data.clone(),
            _ => Bytes::new(),
        };
        Ok(Auth {
            reason,
            props,
            data,
        })
    }

    fn allows_topic_alias(props: &Properties) -> bool {
        props.get(PropertyId::TopicAlias).is_some()
    }
}
