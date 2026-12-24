//! Reconnect delay and lightweight jitter.

use std::time::Duration;

/// Reconnect backoff (exponential with jitter and a configurable cap).
pub(super) fn backoff(attempt: u32, initial: Duration, max: Duration) -> Duration {
    let exp = initial.saturating_mul(1u32 << attempt.min(20));
    let capped = exp.min(max);
    // Downward jitter keeps the delay within 75–100% of the capped interval.
    let jitter = capped.mul_f64(0.25);
    capped.checked_sub(jitter).unwrap_or(capped)
        + Duration::from_millis(rand_jitter_ms(jitter.as_millis() as u64))
}

fn rand_jitter_ms(range: u64) -> u64 {
    if range == 0 {
        0
    } else {
        // Lightweight pseudo-randomness avoids adding a `rand` dependency to the client core; the purity requirement applies only to proto/session/router.
        let t = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        u64::from(t) % (range + 1)
    }
}
