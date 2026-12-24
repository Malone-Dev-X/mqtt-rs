use super::*;
use mqtt_proto::packet::{SubRequest, SubscribeOptions};

const FORMAT: &[u8] = b"\xffS3";

pub(in crate::store_redb) fn encode_session(session: &StoredSession) -> Vec<u8> {
    let mut bytes = FORMAT.to_vec();
    bytes.extend_from_slice(&session.generation.to_le_bytes());
    bytes.push(u8::from(session.clean_start));
    encode_expiry(session.expiry_at, &mut bytes);
    bytes.extend_from_slice(&(session.subscriptions.len() as u32).to_le_bytes());
    for request in &session.subscriptions {
        put_blob(request.filter.as_str().as_bytes(), &mut bytes);
        let options = request.options;
        bytes.push(
            options.qos as u8
                | (u8::from(options.no_local) << 2)
                | (u8::from(options.retain_as_published) << 3)
                | (options.retain_handling << 4),
        );
        bytes.extend_from_slice(&options.subscription_id.unwrap_or(0).to_le_bytes());
    }
    bytes.extend_from_slice(&(session.queued_outbound.len() as u32).to_le_bytes());
    for publish in &session.queued_outbound {
        put_blob(&encode_publish(publish), &mut bytes);
    }
    match &session.principal {
        Some(principal) => put_blob(principal.as_bytes(), &mut bytes),
        None => bytes.extend_from_slice(&u32::MAX.to_le_bytes()),
    }
    bytes
}

pub(in crate::store_redb) fn decode_session(bytes: &[u8]) -> Option<StoredSession> {
    let bytes = bytes.strip_prefix(FORMAT)?;
    let (generation, bytes) = take(bytes, 8)?;
    let generation = u64::from_le_bytes(generation.try_into().ok()?);
    let (bytes, clean_start) = u8_next(bytes)?;
    if clean_start > 1 {
        return None;
    }
    let (expiry, bytes) = take(bytes, 8)?;
    let expiry_at = decode_expiry(expiry)?;
    let (mut bytes, count) = u32_le(bytes)?;
    let mut subscriptions = Vec::new();
    for _ in 0..count {
        let (filter, rest) = blob(bytes)?;
        let (rest, flags) = u8_next(rest)?;
        let (rest, id) = u32_le(rest)?;
        if flags & 0xc0 != 0 || (flags >> 4) > 2 || id > 268_435_455 {
            return None;
        }
        subscriptions.push(SubRequest {
            filter: mqtt_proto::TopicFilter::new(std::str::from_utf8(filter).ok()?).ok()?,
            options: SubscribeOptions {
                qos: QoS::from_bits(flags & 3).ok()?,
                no_local: flags & 4 != 0,
                retain_as_published: flags & 8 != 0,
                retain_handling: flags >> 4,
                subscription_id: (id != 0).then_some(id),
            },
        });
        bytes = rest;
    }
    let (mut bytes, count) = u32_le(bytes)?;
    let mut queued_outbound = Vec::new();
    for _ in 0..count {
        let (publish, rest) = blob(bytes)?;
        queued_outbound.push(decode_publish(publish)?);
        bytes = rest;
    }
    let (bytes, length) = u32_le(bytes)?;
    let (principal, rest) = if length == u32::MAX {
        (None, bytes)
    } else {
        let (principal, rest) = take(bytes, length as usize)?;
        (Some(std::str::from_utf8(principal).ok()?.to_owned()), rest)
    };
    if !rest.is_empty() {
        return None;
    }
    Some(StoredSession {
        client_id: String::new(),
        generation,
        principal,
        clean_start: clean_start != 0,
        subscriptions,
        queued_outbound,
        expiry_at,
    })
}

fn put_blob(value: &[u8], bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&(value.len() as u32).to_le_bytes());
    bytes.extend_from_slice(value);
}

fn blob(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (bytes, length) = u32_le(bytes)?;
    take(bytes, length as usize)
}
