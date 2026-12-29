use super::*;
use mqtt_proto::properties::Properties;
use std::time::Instant;

/// Validated retained record that borrows its payload until materialized.
pub(in crate::store_redb) struct RetainedRecord<'a> {
    topic: TopicName,
    payload: &'a [u8],
    qos: u8,
    expiry_at: Option<Instant>,
    properties: Properties,
    charged_bytes: usize,
}

impl RetainedRecord<'_> {
    pub(in crate::store_redb) fn topic(&self) -> &TopicName {
        &self.topic
    }

    pub(in crate::store_redb) fn expiry_at(&self) -> Option<Instant> {
        self.expiry_at
    }

    pub(in crate::store_redb) fn charged_bytes(&self) -> usize {
        self.charged_bytes
    }

    pub(in crate::store_redb) fn into_message(self) -> RetainedMessage {
        RetainedMessage {
            topic: self.topic,
            payload: Bytes::copy_from_slice(self.payload),
            qos: self.qos,
            expiry_at: self.expiry_at,
            properties: self.properties,
        }
    }
}

pub(in crate::store_redb) fn encode_retained(message: &RetainedMessage) -> Vec<u8> {
    let mut bytes = Vec::new();
    let topic = message.topic.as_str().as_bytes();
    let props = properties_to_bytes(&message.properties);
    bytes.extend_from_slice(&(topic.len() as u32).to_le_bytes());
    bytes.extend_from_slice(topic);
    bytes.extend_from_slice(&(message.payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&message.payload);
    bytes.push(message.qos);
    bytes.extend_from_slice(&(props.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&props);
    encode_expiry(message.expiry_at, &mut bytes);
    bytes
}

pub(in crate::store_redb) fn decode_retained_record(bytes: &[u8]) -> Option<RetainedRecord<'_>> {
    let (bytes, topic_length) = u32_le(bytes)?;
    let (topic, bytes) = take(bytes, topic_length as usize)?;
    let topic = TopicName::new(std::str::from_utf8(topic).ok()?).ok()?;
    let (bytes, payload_length) = u32_le(bytes)?;
    let (payload, bytes) = take(bytes, payload_length as usize)?;
    let (bytes, qos) = u8_next(bytes)?;
    let (bytes, props_length) = u32_le(bytes)?;
    let (props, rest) = take(bytes, props_length as usize)?;
    let expiry_at = if rest.is_empty() {
        None
    } else {
        decode_expiry(rest)?
    };
    let properties = properties_from_bytes(props).ok()?;
    let property_bytes = if properties.is_empty() {
        0
    } else {
        props.len()
    };
    let charged_bytes = topic
        .as_str()
        .len()
        .saturating_add(payload.len())
        .saturating_add(property_bytes);
    Some(RetainedRecord {
        topic,
        payload,
        qos,
        expiry_at,
        properties,
        charged_bytes,
    })
}

pub(in crate::store_redb) fn decode_retained(bytes: &[u8]) -> Option<RetainedMessage> {
    Some(decode_retained_record(bytes)?.into_message())
}
