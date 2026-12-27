//! Versioned outbound state; legacy values contain an unprefixed PUBLISH.

use super::*;
use mqtt_session::{OutboundPhase, StoredOutbound};

// A legacy topic length cannot exceed MQTT's u16 string limit.
const MAGIC: [u8; 4] = u32::MAX.to_le_bytes();

pub(super) fn encode(state: &StoredOutbound) -> Vec<u8> {
    let mut blob = MAGIC.to_vec();
    blob.push(1);
    blob.push(match state.phase {
        OutboundPhase::AwaitingPuback => 0,
        OutboundPhase::AwaitingPubrec => 1,
        OutboundPhase::AwaitingPubcomp => 2,
        _ => u8::MAX,
    });
    blob.extend_from_slice(&state.sequence.to_le_bytes());
    blob.extend_from_slice(&encode_publish(&state.publish));
    blob
}

fn decode(blob: &[u8]) -> Option<StoredOutbound> {
    if !blob.starts_with(&MAGIC) {
        return decode_publish(blob).map(StoredOutbound::from_publish);
    }
    if *blob.get(4)? != 1 {
        return None;
    }
    let phase = match blob.get(5)? {
        0 => OutboundPhase::AwaitingPuback,
        1 => OutboundPhase::AwaitingPubrec,
        2 => OutboundPhase::AwaitingPubcomp,
        _ => return None,
    };
    let sequence = u64::from_le_bytes(blob.get(6..14)?.try_into().ok()?);
    Some(StoredOutbound {
        publish: decode_publish(blob.get(14..)?)?,
        phase,
        sequence,
    })
}

pub(super) fn put(store: &RedbStore, client_id: &str, state: &StoredOutbound) -> StoreResult<()> {
    let pid = state.publish.packet_id.ok_or_else(corrupt)?;
    store.write(
        OUTBOUND,
        key_client_pid(client_id, pid.0),
        Some(encode(state)),
    )
}

pub(super) fn list(store: &RedbStore, client_id: &str) -> StoreResult<Vec<StoredOutbound>> {
    let mut out = Vec::new();
    for (_, blob) in store.scan(OUTBOUND, Some(&prefix_client(client_id)))? {
        out.push(decode(&blob).ok_or_else(corrupt)?);
    }
    out.sort_by_key(|s| (s.sequence, s.publish.packet_id));
    Ok(out)
}

#[cfg(test)]
mod tests;
