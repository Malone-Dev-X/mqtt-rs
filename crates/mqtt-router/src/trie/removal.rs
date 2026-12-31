use super::{Entry, Node};
use mqtt_proto::TopicLevel;

pub(super) fn remove(
    node: &mut Node,
    levels: &[TopicLevel<'_>],
    client_id: &str,
    group: Option<&str>,
    vacated: &mut Vec<(String, String)>,
) -> bool {
    let Some((level, rest)) = levels.split_first() else {
        return remove_bucket(&mut node.subs, client_id, group, vacated);
    };
    match level {
        TopicLevel::Multi => remove_bucket(&mut node.hash, client_id, group, vacated),
        TopicLevel::Literal(name) => {
            let Some(child) = node.literal.get_mut(*name) else {
                return false;
            };
            let removed = remove(child, rest, client_id, group, vacated);
            if child.is_empty() {
                node.literal.remove(*name);
            }
            removed
        }
        TopicLevel::Single => {
            let Some(child) = node.plus.as_mut() else {
                return false;
            };
            let removed = remove(child, rest, client_id, group, vacated);
            if child.is_empty() {
                node.plus = None;
            }
            removed
        }
        _ => false,
    }
}

fn remove_bucket(
    bucket: &mut Vec<Entry>,
    client_id: &str,
    group: Option<&str>,
    vacated: &mut Vec<(String, String)>,
) -> bool {
    let before = bucket.len();
    let mut removed_groups = Vec::new();
    bucket.retain(|entry| {
        let matches =
            entry.sub.client_id == client_id && entry.sub.shared_group.as_deref() == group;
        if matches
            && let (Some(shared), Some(filter)) = (&entry.sub.shared_group, &entry.shared_filter)
        {
            removed_groups.push((shared.clone(), filter.clone()));
        }
        !matches
    });
    if bucket.len() == before {
        return false;
    }
    for (shared, filter) in removed_groups {
        if !bucket
            .iter()
            .any(|entry| entry.sub.shared_group.as_ref() == Some(&shared))
        {
            vacated.push((shared, filter));
        }
    }
    true
}
