//! Result aggregation and shared selection preserve traversal order.

use std::collections::hash_map::Entry;

use mqtt_proto::TopicName;

use crate::trie::{Match, Recipient};
use crate::{RecipientBuffers, Router, SharedStrategy};

impl Router {
    pub(super) fn resolve_into(&self, topic: &TopicName, buf: &mut RecipientBuffers) {
        buf.out.clear();
        if buf.matches.is_empty() {
            return;
        }
        if buf.matches.len() == 1
            && matches!(buf.matches.as_slice(), [Match::Normal(_)])
            && let Some(Match::Normal(recipient)) = buf.matches.pop()
        {
            buf.out.push(recipient);
            return;
        }
        let sticky_hash = if matches!(self.strategy, SharedStrategy::Sticky) {
            fnv1a(topic.as_str().as_bytes())
        } else {
            0
        };
        let RecipientBuffers {
            matches,
            out,
            normal,
            shared,
        } = buf;
        // Select per shared group; aggregate normal matches by client, generation, and
        // delivery-affecting flags (one delivery, all sub_ids, max QoS within each group).
        for m in matches.drain(..) {
            match m {
                Match::Normal(r) => match normal.entry((
                    r.client_id.clone(),
                    r.generation,
                    r.options.no_local,
                    r.options.retain_as_published,
                )) {
                    Entry::Occupied(mut entry) => {
                        let existing = entry.get_mut();
                        if r.options.qos > existing.options.qos {
                            existing.options = r.options;
                        }
                        existing.sub_ids.extend(r.sub_ids);
                    }
                    Entry::Vacant(entry) => {
                        entry.insert(Recipient {
                            client_id: r.client_id,
                            generation: r.generation,
                            options: r.options,
                            sub_ids: r.sub_ids,
                        });
                    }
                },
                Match::Shared {
                    group,
                    filter,
                    recipient,
                } => {
                    shared.entry((group, filter)).or_default().push(recipient);
                }
            }
        }
        // Drain instead of `mem::take`: the maps keep their capacity for the next publish.
        for (_, recipient) in normal.drain() {
            out.push(recipient);
        }
        // Select one member per group, advancing that group's own cursor.
        if !shared.is_empty() {
            match self.strategy {
                SharedStrategy::RoundRobin => {
                    let mut counters = self.rr_counters.lock();
                    for ((group, filter), candidates) in shared.drain() {
                        if candidates.is_empty() {
                            continue;
                        }
                        let cursor = counters.entry((group, filter)).or_insert(0);
                        let n = *cursor;
                        *cursor = cursor.wrapping_add(1);
                        let idx = (n % candidates.len() as u64) as usize;
                        if let Some(r) = candidates.into_iter().nth(idx) {
                            out.push(r);
                        }
                    }
                }
                SharedStrategy::Sticky => {
                    for (_, candidates) in shared.drain() {
                        if candidates.is_empty() {
                            continue;
                        }
                        let idx = (sticky_hash % candidates.len() as u64) as usize;
                        if let Some(r) = candidates.into_iter().nth(idx) {
                            out.push(r);
                        }
                    }
                }
            }
        }
    }
}

fn fnv1a(data: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x1000_0000_01b3);
    }
    hash
}
