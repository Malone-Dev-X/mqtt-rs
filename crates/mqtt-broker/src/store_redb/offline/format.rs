use super::super::*;
use mqtt_proto::{Message, Publish};

const QUEUE_MAGIC: [u8; 4] = u32::MAX.to_le_bytes();
const QUEUE_VERSION: u8 = 1;
const META_LEN: usize = 4 + 1 + 8 + 8 + 8;

#[derive(Clone, Copy)]
pub(super) struct QueueMeta {
    pub next_sequence: u64,
    pub entries: usize,
    pub bytes: usize,
}

pub(super) enum StoredQueue {
    Meta(QueueMeta),
    Legacy(OfflineQueue),
}

pub(super) fn parse_queue(bytes: &[u8]) -> Option<StoredQueue> {
    if bytes.len() == META_LEN && bytes.starts_with(&QUEUE_MAGIC) {
        decode_meta(bytes).map(StoredQueue::Meta)
    } else {
        decode(bytes).map(StoredQueue::Legacy)
    }
}

pub(super) fn encode_meta(meta: &QueueMeta) -> Option<Vec<u8>> {
    let entries = u64::try_from(meta.entries).ok()?;
    let bytes = u64::try_from(meta.bytes).ok()?;
    let mut value = QUEUE_MAGIC.to_vec();
    value.push(QUEUE_VERSION);
    value.extend_from_slice(&meta.next_sequence.to_le_bytes());
    value.extend_from_slice(&entries.to_le_bytes());
    value.extend_from_slice(&bytes.to_le_bytes());
    Some(value)
}

fn decode_meta(bytes: &[u8]) -> Option<QueueMeta> {
    if bytes.len() != META_LEN || bytes.get(4) != Some(&QUEUE_VERSION) {
        return None;
    }
    let next_sequence = u64::from_le_bytes(bytes.get(5..13)?.try_into().ok()?);
    let entries = u64::from_le_bytes(bytes.get(13..21)?.try_into().ok()?);
    let bytes = u64::from_le_bytes(bytes.get(21..29)?.try_into().ok()?);
    Some(QueueMeta {
        next_sequence,
        entries: usize::try_from(entries).ok()?,
        bytes: usize::try_from(bytes).ok()?,
    })
}

pub(super) fn encode_entry(entry: &StoredOffline) -> Vec<u8> {
    let mut bytes = Vec::new();
    append_entry(entry, &mut bytes);
    bytes
}

pub(super) fn decode_entry(bytes: &[u8]) -> Option<StoredOffline> {
    let (entry, rest) = parse_entry(bytes)?;
    rest.is_empty().then_some(entry)
}

fn append_entry(entry: &StoredOffline, bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&entry.sequence.to_le_bytes());
    encode_expiry(entry.expiry_at, bytes);
    let message = &entry.message;
    let publish = Publish::new(message.topic.clone(), message.payload.clone(), message.qos)
        .retain(message.retain)
        .props(message.properties.clone());
    let publish = encode_publish(&publish);
    bytes.extend_from_slice(&(publish.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&publish);
}

fn parse_entry(bytes: &[u8]) -> Option<(StoredOffline, &[u8])> {
    let (sequence, rest) = take(bytes, 8)?;
    let sequence = u64::from_le_bytes(sequence.try_into().ok()?);
    let (expiry, rest) = take(rest, 8)?;
    let expiry_at = decode_expiry(expiry)?;
    let (rest, length) = u32_le(rest)?;
    let (publish, rest) = take(rest, length as usize)?;
    let publish = decode_publish(publish)?;
    Some((
        StoredOffline {
            sequence,
            expiry_at,
            message: Message::new(publish.topic, publish.payload, publish.qos)
                .retain(publish.retain)
                .properties(publish.props),
        },
        rest,
    ))
}

#[cfg(test)]
pub(in crate::store_redb) fn encode(queue: &OfflineQueue) -> Vec<u8> {
    let mut bytes = queue.next_sequence().to_le_bytes().to_vec();
    for entry in queue.iter() {
        append_entry(entry, &mut bytes);
    }
    bytes
}

pub(super) fn decode(bytes: &[u8]) -> Option<OfflineQueue> {
    let (sequence, mut bytes) = take(bytes, 8)?;
    let next_sequence = u64::from_le_bytes(sequence.try_into().ok()?);
    let mut queue = OfflineQueue::with_next_sequence(next_sequence);
    while !bytes.is_empty() {
        let (entry, rest) = parse_entry(bytes)?;
        if entry.sequence >= next_sequence
            || queue
                .back()
                .is_some_and(|back| back.sequence >= entry.sequence)
        {
            return None;
        }
        queue.push_back(entry);
        bytes = rest;
    }
    Some(queue)
}
