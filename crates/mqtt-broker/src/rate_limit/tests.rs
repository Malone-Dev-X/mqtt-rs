//! Unit tests for the ingress PUBLISH token bucket (deterministic; no wall-clock sleeps).

use std::time::{Duration, Instant};

use super::TokenBucket;

/// A fresh burst of `rate` messages passes, the next one over budget fails (no refill at a
/// fixed `now`).
#[test]
fn burst_then_drop() {
    let mut b = TokenBucket::new(5);
    let now = Instant::now(); // now >= b.last
    for _ in 0..5 {
        assert!(b.try_acquire(now));
    }
    assert!(!b.try_acquire(now));
}

/// A disabled limiter (rate 0) never drops.
#[test]
fn disabled_always_allows() {
    let mut b = TokenBucket::new(0);
    let now = Instant::now();
    for _ in 0..1000 {
        assert!(b.try_acquire(now));
    }
}

/// Emptying the bucket at one instant, then advancing the clock refills up to the rate.
#[test]
fn refills_over_elapsed_time() {
    let mut b = TokenBucket::new(10);
    let t0 = Instant::now(); // t0 >= b.last
    for _ in 0..10 {
        assert!(b.try_acquire(t0));
    }
    assert!(!b.try_acquire(t0));
    let t1 = t0 + Duration::from_secs(1); // +1s at 10/s = a full bucket
    for _ in 0..10 {
        assert!(b.try_acquire(t1));
    }
}

/// A bucket shared by "connections" caps the total: M+J acquires -> exactly M pass, J drop.
#[test]
fn shared_bucket_caps_total() {
    let mut b = TokenBucket::new(3);
    let now = Instant::now();
    let results = (0..5).map(|_| b.try_acquire(now)).collect::<Vec<_>>();
    assert_eq!(results, [true, true, true, false, false]);
}
