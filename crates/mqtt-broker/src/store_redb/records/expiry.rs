use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// Wall-clock deadlines include downtime; runtime expiration continues to use Instant.
pub(in crate::store_redb) fn encode_expiry(expiry: Option<Instant>, bytes: &mut Vec<u8>) {
    let deadline = expiry.map_or(u64::MAX, |at| {
        let now = Instant::now();
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let deadline = if at >= now {
            wall.saturating_add(at.duration_since(now))
        } else {
            wall.saturating_sub(now.duration_since(at))
        };
        u64::try_from(deadline.as_millis())
            .unwrap_or(u64::MAX - 1)
            .min(u64::MAX - 1)
    });
    bytes.extend_from_slice(&deadline.to_le_bytes());
}

pub(in crate::store_redb) fn decode_expiry(bytes: &[u8]) -> Option<Option<Instant>> {
    let deadline = u64::from_le_bytes(bytes.try_into().ok()?);
    if deadline == u64::MAX {
        return Some(None);
    }
    let wall = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    let deadline = Duration::from_millis(deadline);
    let now = Instant::now();
    Some(Some(if deadline >= wall {
        now.checked_add(deadline - wall)?
    } else {
        now.checked_sub(wall - deadline)?
    }))
}
