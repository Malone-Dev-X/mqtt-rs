//! Binary records shared by the redb tables.

use super::*;

mod expiry;
mod session;
mod will;
pub(super) use expiry::{decode_expiry, encode_expiry};
pub(super) use session::{decode_session, encode_session};
pub(super) use will::{decode_will, encode_will};

#[cfg(test)]
mod tests;

pub(super) fn encode_publish(publish: &Publish) -> Vec<u8> {
    let topic = publish.topic.as_str().as_bytes();
    let props = properties_to_bytes(&publish.props);
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(topic.len() as u32).to_le_bytes());
    bytes.extend_from_slice(topic);
    bytes.extend_from_slice(&publish.packet_id.map_or(0, PacketId::get).to_le_bytes());
    bytes.push(publish.qos as u8);
    bytes.push(u8::from(publish.dup) | (u8::from(publish.retain) << 1));
    bytes.extend_from_slice(&(props.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&props);
    bytes.extend_from_slice(&publish.payload);
    bytes
}

pub(super) fn decode_publish(bytes: &[u8]) -> Option<Publish> {
    let (bytes, topic_length) = u32_le(bytes)?;
    let (topic, bytes) = take(bytes, topic_length as usize)?;
    let (bytes, packet_id) = u16_le(bytes)?;
    let (bytes, qos) = u8_next(bytes)?;
    let (bytes, flags) = u8_next(bytes)?;
    let (bytes, props_length) = u32_le(bytes)?;
    let (props, payload) = take(bytes, props_length as usize)?;
    Some(Publish {
        topic: TopicName::new(std::str::from_utf8(topic).ok()?).ok()?,
        packet_id: if packet_id == 0 {
            None
        } else {
            Some(PacketId::new(packet_id).ok()?)
        },
        qos: QoS::from_bits(qos).ok()?,
        dup: flags & 1 != 0,
        retain: flags & 2 != 0,
        payload: Bytes::copy_from_slice(payload),
        props: properties_from_bytes(props).ok()?,
    })
}

pub(super) fn encode_retained(message: &RetainedMessage) -> Vec<u8> {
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

pub(super) fn decode_retained(bytes: &[u8]) -> Option<RetainedMessage> {
    let (bytes, topic_length) = u32_le(bytes)?;
    let (topic, bytes) = take(bytes, topic_length as usize)?;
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
    Some(RetainedMessage {
        topic: TopicName::new(std::str::from_utf8(topic).ok()?).ok()?,
        payload: Bytes::copy_from_slice(payload),
        qos,
        expiry_at,
        properties: properties_from_bytes(props).ok()?,
    })
}

pub(super) fn u32_le(bytes: &[u8]) -> Option<(&[u8], u32)> {
    Some((
        bytes.get(4..)?,
        u32::from_le_bytes(bytes.get(..4)?.try_into().ok()?),
    ))
}

fn u16_le(bytes: &[u8]) -> Option<(&[u8], u16)> {
    Some((
        bytes.get(2..)?,
        u16::from_le_bytes(bytes.get(..2)?.try_into().ok()?),
    ))
}

fn u8_next(bytes: &[u8]) -> Option<(&[u8], u8)> {
    Some((bytes.get(1..)?, *bytes.first()?))
}

pub(super) fn take(bytes: &[u8], length: usize) -> Option<(&[u8], &[u8])> {
    Some((bytes.get(..length)?, bytes.get(length..)?))
}
