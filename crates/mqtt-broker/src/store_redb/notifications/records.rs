use super::*;

pub(in crate::store_redb) fn encode(n: &Notification) -> StoreResult<Vec<u8>> {
    let mut out = Vec::new();
    for text in [&n.client_id, &n.principal] {
        out.extend_from_slice(
            &u32::try_from(text.len())
                .map_err(store_error)?
                .to_le_bytes(),
        );
        out.extend_from_slice(text.as_bytes());
    }
    out.extend_from_slice(&n.generation.to_le_bytes());
    out.extend_from_slice(&n.version.to_le_bytes());
    match &n.kind {
        NotificationKind::Durable => out.push(0),
        NotificationKind::Live {
            boot,
            instance,
            message,
            expiry,
        } => {
            out.push(1);
            out.extend_from_slice(&boot.to_le_bytes());
            out.extend_from_slice(&instance.to_le_bytes());
            encode_expiry(*expiry, &mut out);
            let publish = Publish::new(message.topic.clone(), message.payload.clone(), message.qos)
                .retain(message.retain)
                .props(message.properties.clone());
            out.extend_from_slice(&encode_publish(&publish));
        }
    }
    Ok(out)
}

pub(in crate::store_redb) fn decode(mut bytes: &[u8]) -> Option<Notification> {
    let mut texts = Vec::new();
    for _ in 0..2 {
        let (rest, len) = u32_le(bytes)?;
        let (text, rest) = take(rest, len as usize)?;
        texts.push(std::str::from_utf8(text).ok()?.to_owned());
        bytes = rest;
    }
    let (generation, bytes) = take(bytes, 8)?;
    let (version, bytes) = take(bytes, 8)?;
    let generation = u64::from_le_bytes(generation.try_into().ok()?);
    let version = u64::from_le_bytes(version.try_into().ok()?);
    let (&tag, bytes) = bytes.split_first()?;
    let kind = match tag {
        0 if bytes.is_empty() => NotificationKind::Durable,
        1 => {
            let (boot, bytes) = take(bytes, 8)?;
            let (instance, bytes) = take(bytes, 8)?;
            let (expiry, bytes) = take(bytes, 8)?;
            let publish = decode_publish(bytes)?;
            NotificationKind::Live {
                boot: u64::from_le_bytes(boot.try_into().ok()?),
                instance: u64::from_le_bytes(instance.try_into().ok()?),
                expiry: decode_expiry(expiry)?,
                message: mqtt_proto::Message::new(publish.topic, publish.payload, publish.qos)
                    .retain(publish.retain)
                    .properties(publish.props),
            }
        }
        _ => return None,
    };
    let mut text = texts.into_iter();
    Some(Notification {
        client_id: text.next()?,
        principal: text.next()?,
        generation,
        version,
        kind,
    })
}
