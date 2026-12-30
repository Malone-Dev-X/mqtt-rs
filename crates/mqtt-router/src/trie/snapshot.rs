use super::Trie;
use mqtt_proto::TopicFilter;
use mqtt_proto::packet::SubRequest;

impl Trie {
    /// Rebuild a client's stored subscriptions, restoring shared `$share/...` wire filters.
    pub fn client_subscriptions(&self, client_id: &str) -> Vec<SubRequest> {
        let Some(entries) = self.clients.get(client_id) else {
            return Vec::new();
        };
        entries
            .iter()
            .filter_map(|entry| {
                let filter = match &entry.shared_group {
                    Some(group) => {
                        let wire = format!("$share/{group}/{}", entry.filter.as_str());
                        TopicFilter::new(wire).ok()?
                    }
                    None => entry.filter.clone(),
                };
                Some(SubRequest {
                    filter,
                    options: entry.options,
                })
            })
            .collect()
    }
}
