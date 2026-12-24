//! Trie traversal for one topic, filling the caller's match buffer.

use std::str::Split;

use super::{Entry, Match, Node, Recipient};

/// Traverse matched filter levels; shared filter text was captured at subscribe time.
///
/// `levels` is a clonable topic-level iterator: each branch consumes one level from its own
/// clone, so normal matching stays allocation-free.
pub(super) fn walk<'a>(
    node: &'a Node,
    levels: &mut Split<'a, char>,
    pos: usize,
    is_system: bool,
    out: &mut Vec<Match>,
) {
    if !(is_system && pos == 0) {
        for entry in &node.hash {
            push(out, entry);
        }
    }
    let Some(level) = levels.clone().next() else {
        for entry in &node.subs {
            push(out, entry);
        }
        return;
    };
    if let Some((_, child)) = node.literal.get_key_value(level) {
        let mut next = levels.clone();
        next.next();
        walk(child, &mut next, pos + 1, is_system, out);
    }
    if !(is_system && pos == 0)
        && let Some(plus) = &node.plus
    {
        let mut next = levels.clone();
        next.next();
        walk(plus, &mut next, pos + 1, is_system, out);
    }
}

fn push(out: &mut Vec<Match>, entry: &Entry) {
    let sub = &entry.sub;
    let recipient = Recipient {
        client_id: sub.client_id.clone(),
        generation: sub.generation,
        options: sub.options,
        sub_ids: sub.options.subscription_id.into_iter().collect(),
    };
    match (&sub.shared_group, &entry.shared_filter) {
        (Some(group), Some(filter)) => {
            out.push(Match::Shared {
                group: group.clone(),
                filter: filter.clone(),
                recipient,
            });
        }
        _ => out.push(Match::Normal(recipient)),
    }
}
