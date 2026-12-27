use super::*;
use crate::{auth::Identity, store::StoredWill};

pub(in crate::store_redb) fn encode_will(will: &StoredWill) -> StoreResult<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&will.id.to_le_bytes());
    encode_expiry(Some(will.deadline), &mut bytes);
    let principal = will.identity.principal.as_bytes();
    let length = u32::try_from(principal.len()).map_err(store_error)?;
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(principal);
    let msg = &will.message;
    let publish = Publish::new(msg.topic.clone(), msg.payload.clone(), msg.qos)
        .retain(msg.retain)
        .props(msg.properties.clone());
    let body = encode_publish(&publish);
    bytes.extend_from_slice(
        &u32::try_from(body.len())
            .map_err(store_error)?
            .to_le_bytes(),
    );
    bytes.extend_from_slice(&body);
    Ok(bytes)
}

pub(in crate::store_redb) fn decode_will(client_id: String, bytes: &[u8]) -> Option<StoredWill> {
    let (id, bytes) = take(bytes, 8)?;
    let id = u64::from_le_bytes(id.try_into().ok()?);
    let (expiry, bytes) = take(bytes, 8)?;
    let deadline = decode_expiry(expiry)??;
    let (bytes, length) = u32_le(bytes)?;
    let (principal, bytes) = take(bytes, length as usize)?;
    let principal = std::str::from_utf8(principal).ok()?.to_owned();
    let (body, length) = u32_le(bytes)?;
    if body.len() != length as usize {
        return None;
    }
    let publish = decode_publish(body)?;
    if publish.packet_id.is_some()
        || publish.dup
        || publish
            .props
            .get(mqtt_proto::PropertyId::WillDelayInterval)
            .is_some()
    {
        return None;
    }
    Some(StoredWill {
        id,
        identity: Identity {
            client_id,
            principal,
            groups: Vec::new(),
        },
        deadline,
        message: mqtt_proto::Message::new(publish.topic, publish.payload, publish.qos)
            .retain(publish.retain)
            .properties(publish.props),
    })
}
