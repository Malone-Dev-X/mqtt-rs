//! Ingress PUBLISH rate limiting.
//!
//! A token bucket with a one-second burst that refills at a fixed messages-per-second rate.
//! A `rate` of `0` disables the limiter entirely, so an unset `BrokerConfig` limit is a no-op.

use std::time::Instant;

/// Per-second ingress limiter with a one-second burst allowance.
#[derive(Debug)]
pub struct TokenBucket {
    /// Refill rate (messages per second); `0` disables the limiter.
    rate: u64,
    /// Available tokens (fractional; one token per allowed message), bounded by `rate`.
    tokens: f64,
    /// Last refill point.
    last: Instant,
}

impl TokenBucket {
    /// Create a limiter at `rate` messages/second, starting full (burst of one second).
    #[must_use]
    pub fn new(rate: u64) -> Self {
        Self {
            rate,
            tokens: rate as f64,
            last: Instant::now(),
        }
    }

    /// Consume one token, refilling lazily from the elapsed time.
    ///
    /// Returns `true` and consumes a token when a message is allowed; returns `false` (no
    /// consumption) when over budget. A disabled limiter (`rate == 0`) always allows.
    pub fn try_acquire(&mut self, now: Instant) -> bool {
        if self.rate == 0 {
            return true;
        }
        let add = now.duration_since(self.last).as_secs_f64() * self.rate as f64;
        self.tokens = (self.tokens + add).min(self.rate as f64);
        self.last = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests;
