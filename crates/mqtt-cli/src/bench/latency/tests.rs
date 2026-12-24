use super::{CAPACITY, LatencySamples};
use crate::bench::Xorshift;

#[test]
fn short_benchmarks_keep_every_observation() {
    let mut samples = LatencySamples::new();
    for value in [1.0, 2.0, 3.0] {
        samples.push(value);
    }
    assert_eq!(samples.snapshot(), [1.0, 2.0, 3.0]);
}

#[test]
fn later_observations_remain_eligible_after_capacity() {
    let mut samples = LatencySamples::new();
    samples.rng = Xorshift(1);
    for _ in 0..CAPACITY {
        samples.push(0.0);
    }
    for _ in 0..CAPACITY {
        samples.push(1.0);
    }
    let values = samples.snapshot();
    assert_eq!(values.len(), 65_536);
    assert!(values.contains(&0.0));
    assert!(values.contains(&1.0));
}
