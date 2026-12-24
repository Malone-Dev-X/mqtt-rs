//! Injected time types (pure logic, always inject time).
//!
//! std builds reuse `std::time::{Instant, Duration}` (unchanged public API; no broker/client changes).
//! no_std builds provide minimal monotonic nanosecond types (callers inject [`Instant`] as `u128` ns /
//! [`Duration`] as `u64` ns), keeping the state machine independent of `std`.
#[cfg(feature = "std")]
pub use std::time::{Duration, Instant};

#[cfg(not(feature = "std"))]
mod inner {
    use core::ops::{Add, Div, Sub};

    /// Monotonic instant (caller-injected nanoseconds from an arbitrary epoch).
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    pub struct Instant(pub u128);

    /// Duration in nanoseconds.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    pub struct Duration(pub u64);

    impl Duration {
        /// Zero duration.
        pub const ZERO: Duration = Duration(0);
        /// Construct from seconds.
        pub const fn from_secs(s: u32) -> Duration {
            Duration(s as u64 * 1_000_000_000)
        }
        /// Construct from milliseconds.
        pub const fn from_millis(m: u32) -> Duration {
            Duration(m as u64 * 1_000_000)
        }
    }

    impl Add for Duration {
        type Output = Duration;
        fn add(self, o: Self) -> Self {
            Duration(self.0.saturating_add(o.0))
        }
    }

    impl Sub for Duration {
        type Output = Duration;
        fn sub(self, o: Self) -> Self {
            Duration(self.0.saturating_sub(o.0))
        }
    }

    impl Div<u32> for Duration {
        type Output = Duration;
        fn div(self, o: u32) -> Self {
            Duration(self.0 / u64::from(o))
        }
    }

    impl Add<Duration> for Instant {
        type Output = Instant;
        fn add(self, o: Duration) -> Self {
            Instant(self.0.saturating_add(u128::from(o.0)))
        }
    }

    impl Instant {
        /// Elapsed time since `other` (saturates at 0 if `other` is later).
        /// Matches `std::time::Instant::duration_since(self, other)` (by value).
        pub fn duration_since(self, other: Instant) -> Duration {
            Duration((self.0.saturating_sub(other.0)) as u64)
        }
    }
}

#[cfg(not(feature = "std"))]
pub use inner::{Duration, Instant};
