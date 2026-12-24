//! Allocation-free wire lengths shared by publication admission and encoding checks.

use crate::{
    MalformedErrorDetail, Properties, Property, ProtoError, ProtocolVersion, Publish, QoS,
};

pub(crate) fn remaining_length_width(value: usize) -> Result<usize, ProtoError> {
    match value {
        0..=127 => Ok(1),
        128..=16_383 => Ok(2),
        16_384..=2_097_151 => Ok(3),
        2_097_152..=268_435_455 => Ok(4),
        _ => Err(ProtoError::MalformedVarint),
    }
}

fn add(left: usize, right: usize) -> Result<usize, ProtoError> {
    left.checked_add(right).ok_or(ProtoError::MalformedVarint)
}

fn prefixed_len(value: usize) -> Result<usize, ProtoError> {
    if value > u16::MAX as usize {
        return Err(ProtoError::StringTooLong);
    }
    add(2, value)
}

/// Wire length of one property value, excluding its identifier byte.
///
/// Also called by [`Properties::insert`], so a property that cannot be
/// represented on the wire cannot enter the set in the first place.
pub(crate) fn property_value_len(property: &Property) -> Result<usize, ProtoError> {
    match property {
        Property::PayloadFormatIndicator(_)
        | Property::RequestProblemInformation(_)
        | Property::RequestResponseInformation(_)
        | Property::MaximumQoS(_)
        | Property::RetainAvailable(_)
        | Property::WildcardSubscriptionAvailable(_)
        | Property::SubscriptionIdentifierAvailable(_)
        | Property::SharedSubscriptionAvailable(_) => Ok(1),
        Property::MessageExpiryInterval(_)
        | Property::SessionExpiryInterval(_)
        | Property::WillDelayInterval(_)
        | Property::MaximumPacketSize(_) => Ok(4),
        Property::ReceiveMaximum(_)
        | Property::ServerKeepAlive(_)
        | Property::TopicAliasMaximum(_)
        | Property::TopicAlias(_) => Ok(2),
        Property::SubscriptionIdentifier(value) => remaining_length_width(*value as usize),
        Property::ContentType(value)
        | Property::ResponseTopic(value)
        | Property::AssignedClientIdentifier(value)
        | Property::AuthenticationMethod(value)
        | Property::ResponseInformation(value)
        | Property::ServerReference(value)
        | Property::ReasonString(value) => prefixed_len(value.len()),
        Property::CorrelationData(value) | Property::AuthenticationData(value) => {
            prefixed_len(value.len())
        }
        Property::UserProp(value) => add(
            prefixed_len(value.key.len())?,
            prefixed_len(value.value.len())?,
        ),
    }
}

impl Properties {
    /// Encoded properties, including their length prefix; omitted in MQTT 3.
    pub fn encoded_len(&self, version: ProtocolVersion) -> Result<usize, ProtoError> {
        if version != ProtocolVersion::V5 {
            return Ok(0);
        }
        let body = self.iter().try_fold(0, |total, property| {
            add(total, add(1, property_value_len(property)?)?)
        })?;
        add(remaining_length_width(body)?, body)
    }
}

impl Publish {
    /// Complete encoded frame length, including the fixed header and Remaining Length.
    pub fn encoded_len(&self, version: ProtocolVersion) -> Result<usize, ProtoError> {
        let packet_id = if self.qos == QoS::AtMostOnce {
            0
        } else {
            if self.packet_id.is_none() {
                return Err(ProtoError::Malformed(
                    MalformedErrorDetail::PublishPacketIdRequired,
                ));
            }
            2
        };
        let header = add(prefixed_len(self.topic.as_str().len())?, packet_id)?;
        let body = add(
            add(header, self.props.encoded_len(version)?)?,
            self.payload.len(),
        )?;
        add(add(1, remaining_length_width(body)?)?, body)
    }
}
