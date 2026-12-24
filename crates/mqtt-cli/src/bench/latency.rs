//! Reservoir samples keep long benchmarks independent of publication count.

use super::Xorshift;

const CAPACITY: usize = 65_536;

pub(super) struct LatencySamples {
    values: Vec<f64>,
    seen: u64,
    rng: Xorshift,
}

impl LatencySamples {
    pub(super) fn new() -> Self {
        Self {
            values: Vec::with_capacity(CAPACITY),
            seen: 0,
            rng: Xorshift::new(),
        }
    }

    pub(super) fn push(&mut self, value: f64) {
        self.seen += 1;
        if self.values.len() < CAPACITY {
            self.values.push(value);
        } else {
            // Later observations can replace earlier ones throughout the run.
            let index = self.rng.next() % self.seen;
            if index < CAPACITY as u64 {
                self.values[index as usize] = value;
            }
        }
    }

    pub(super) fn len(&self) -> usize {
        self.values.len()
    }

    pub(super) fn snapshot(&self) -> Vec<f64> {
        self.values.clone()
    }
}

#[cfg(test)]
mod tests;
