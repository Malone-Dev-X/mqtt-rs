use super::{Node, Sub, Trie};
use mqtt_proto::TopicFilter;
use mqtt_proto::packet::SubRequest;

impl Trie {
    /// Rebuild a client's stored subscriptions, restoring shared `$share/...` wire filters.
    pub fn client_subscriptions(&self, client_id: &str) -> Vec<SubRequest> {
        let mut out = Vec::new();
        collect(&self.root, &mut Vec::new(), client_id, &mut out);
        out
    }
}

fn push(sub: &Sub, levels: &[&str], client_id: &str, out: &mut Vec<SubRequest>) {
    if sub.client_id != client_id {
        return;
    }
    let filter = levels.join("/");
    let filter = match &sub.shared_group {
        Some(group) => format!("$share/{group}/{filter}"),
        None => filter,
    };
    if let Ok(filter) = TopicFilter::new(filter) {
        out.push(SubRequest {
            filter,
            options: sub.options,
        });
    }
}

fn collect<'a>(
    node: &'a Node,
    levels: &mut Vec<&'a str>,
    client_id: &str,
    out: &mut Vec<SubRequest>,
) {
    for entry in &node.subs {
        push(&entry.sub, levels, client_id, out);
    }
    levels.push("#");
    for entry in &node.hash {
        push(&entry.sub, levels, client_id, out);
    }
    levels.pop();
    for (level, child) in &node.literal {
        levels.push(level);
        collect(child, levels, client_id, out);
        levels.pop();
    }
    if let Some(child) = &node.plus {
        levels.push("+");
        collect(child, levels, client_id, out);
        levels.pop();
    }
}
