use super::{Entry, Node};
use mqtt_proto::TopicLevel;

pub(super) fn remove(
    node: &mut Node,
    levels: &[TopicLevel<'_>],
    client_id: &str,
    group: Option<&str>,
) -> bool {
    let Some((level, rest)) = levels.split_first() else {
        return remove_bucket(&mut node.subs, client_id, group);
    };
    match level {
        TopicLevel::Multi => remove_bucket(&mut node.hash, client_id, group),
        TopicLevel::Literal(name) => {
            let Some(child) = node.literal.get_mut(*name) else {
                return false;
            };
            let removed = remove(child, rest, client_id, group);
            if child.is_empty() {
                node.literal.remove(*name);
            }
            removed
        }
        TopicLevel::Single => {
            let Some(child) = node.plus.as_mut() else {
                return false;
            };
            let removed = remove(child, rest, client_id, group);
            if child.is_empty() {
                node.plus = None;
            }
            removed
        }
        _ => false,
    }
}

fn remove_bucket(bucket: &mut Vec<Entry>, client_id: &str, group: Option<&str>) -> bool {
    let before = bucket.len();
    bucket.retain(|entry| {
        !(entry.sub.client_id == client_id && entry.sub.shared_group.as_deref() == group)
    });
    bucket.len() != before
}
