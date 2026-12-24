//! Connection-scoped inbound and outbound topic aliases.

use super::*;
use crate::error::SessionError;

impl Session {
    /// Resolve inbound Topic Alias: reject alias 0, aliases above the local maximum,
    /// or empty topic + unknown alias. Rewrite `publish.topic` in place on success.
    pub(super) fn resolve_inbound_alias(
        &mut self,
        publish: &mut Publish,
    ) -> Result<(), SessionError> {
        let Some(alias) = self.inbound_topic_alias(publish) else {
            if publish.topic.as_str().is_empty() {
                return Err(SessionError::ProtocolError("empty topic without alias"));
            }
            return Ok(());
        };
        if alias == 0 || alias > self.config.inbound_topic_alias_max {
            return Err(SessionError::ProtocolError(
                "topic alias exceeds local maximum",
            ));
        }
        if publish.topic.as_str().is_empty() {
            match self.alias_in.get(&alias) {
                Some(t) => publish.topic = t.clone(),
                None => return Err(SessionError::ProtocolError("unknown topic alias")),
            }
        } else {
            self.alias_in.insert(alias, publish.topic.clone());
        }
        // Aliases belong to this connection, never to application delivery or durable message data.
        publish.props = publish
            .props
            .iter()
            .filter(|property| !matches!(property, mqtt_proto::properties::Property::TopicAlias(_)))
            .cloned()
            .collect();
        Ok(())
    }

    /// Allocate outbound Topic Aliases when the peer's topic_alias_max>0:
    /// reuse matching slots or take the next empty slot; omit aliases once the limit is reached.
    pub(super) fn assign_outbound_alias(&mut self, publish: &mut Publish) {
        if self.config.topic_alias_max == 0 {
            return;
        }
        // An alias adds metadata to the full-topic frame. Test a candidate before
        // reserving its connection-scoped slot or changing the packet.
        let mut candidate = publish.clone();
        if candidate
            .props
            .insert(mqtt_proto::Property::TopicAlias(1))
            .is_err()
            || candidate
                .encoded_len(self.config.protocol_version)
                .map_or(true, |size| {
                    size as u64 > u64::from(self.config.max_packet_size)
                })
        {
            return;
        }
        let topic = publish.topic.as_str();
        for (i, slot) in self.alias_out.iter().enumerate() {
            if slot.as_deref() == Some(topic) {
                let _ = publish
                    .props
                    .insert(mqtt_proto::properties::Property::TopicAlias(i as u16 + 1));
                return;
            }
        }
        if self.alias_out.len() < self.config.topic_alias_max as usize {
            let id = (self.alias_out.len() + 1) as u16;
            self.alias_out.push(Some(String::from(topic)));
            let _ = publish
                .props
                .insert(mqtt_proto::properties::Property::TopicAlias(id));
        }
    }

    /// Get a PUBLISH Topic Alias property (None if absent).
    fn inbound_topic_alias(&self, publish: &Publish) -> Option<u16> {
        match publish
            .props
            .get(mqtt_proto::properties::PropertyId::TopicAlias)
        {
            Some(mqtt_proto::properties::Property::TopicAlias(v)) => Some(*v),
            _ => None,
        }
    }
}
