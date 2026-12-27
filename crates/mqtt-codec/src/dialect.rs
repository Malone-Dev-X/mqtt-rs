//! Protocol dialect abstraction for MQTT 3.x vs 5.0 wire differences.

use mqtt_proto::QoS;
use mqtt_proto::packet::{Auth, Connack, Disconnect, SubscribeOptions, Unsuback, UnsubackReason};
use mqtt_proto::properties::Properties;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::TopicFilter;
use mqtt_proto::{PacketKind, ProtocolVersion};

use crate::decode::reader::Reader;
use crate::encode::wire::WireSink;
use crate::error::CodecError;

mod v3;
mod v5;

pub(crate) use v3::V3Dialect;
pub(crate) use v5::V5Dialect;

/// Version-specific wire behavior shared by packet decoders and encoders.
pub(crate) trait ProtocolDialect {
    fn decode_properties(reader: &mut Reader) -> Result<Properties, CodecError>;
    fn encode_properties<S: WireSink>(props: &Properties, body: &mut S);
    fn decode_connack_reason(reader: &mut Reader) -> Result<ReasonCode, CodecError>;
    fn encode_connack<S: WireSink>(connack: &Connack, body: &mut S);
    fn decode_ack(
        reader: &mut Reader,
        kind: PacketKind,
    ) -> Result<(ReasonCode, Properties), CodecError>;
    fn encode_ack<S: WireSink>(reason: ReasonCode, props: &Properties, body: &mut S);
    fn decode_subscribe_options(
        opts: u8,
        filter: &TopicFilter,
    ) -> Result<SubscribeOptions, CodecError>;
    fn encode_subscribe_options(
        options: &SubscribeOptions,
        filter: &TopicFilter,
    ) -> Result<u8, CodecError>;
    fn validate_sub_reason(code: u8, kind: PacketKind) -> Result<ReasonCode, CodecError>;
    fn decode_unsuback_entries(reader: &mut Reader) -> Result<Vec<UnsubackReason>, CodecError>;
    fn encode_unsuback<S: WireSink>(unsuback: &Unsuback, body: &mut S);
    fn decode_disconnect(reader: &mut Reader) -> Result<Disconnect, CodecError>;
    fn encode_disconnect<S: WireSink>(disconnect: &Disconnect, body: &mut S);
    fn decode_auth(reader: &mut Reader) -> Result<Auth, CodecError>;
    fn allows_topic_alias(props: &Properties) -> bool;
}

/// Decode properties using the version determined by a CONNECT packet.
pub(crate) fn decode_properties_for(
    version: ProtocolVersion,
    reader: &mut Reader,
) -> Result<Properties, CodecError> {
    match version {
        ProtocolVersion::V5 => V5Dialect::decode_properties(reader),
        ProtocolVersion::V31 | ProtocolVersion::V311 => V3Dialect::decode_properties(reader),
        _ => Err(CodecError::Proto(
            mqtt_proto::ProtoError::UnsupportedProtocol {
                name: "MQTT".into(),
                level: version as u8,
            },
        )),
    }
}

fn qos_from_bits(bits: u8) -> Result<QoS, CodecError> {
    QoS::from_bits(bits & 0b11).map_err(CodecError::Proto)
}
