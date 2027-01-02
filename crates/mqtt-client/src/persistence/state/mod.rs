//! Persistent aggregate queries and subscription/offline mutations.

mod exchanges;

use std::io;

use mqtt_proto::Message;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::TopicFilter;
use mqtt_session::PersistRecord;

use super::{Persistence, StoredSubscription};

impl Persistence {
    /// Discard all state, used when a clean start replaces any previous local session.
    pub(crate) fn clear_all(&mut self) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let previous = (
            std::mem::take(&mut self.assigned_client_id),
            std::mem::take(&mut self.offline),
            std::mem::take(&mut self.subscriptions),
            std::mem::take(&mut self.outbound),
            std::mem::take(&mut self.inbound),
        );
        if let Err(error) = self.save() {
            self.assigned_client_id = previous.0;
            self.offline = previous.1;
            self.subscriptions = previous.2;
            self.outbound = previous.3;
            self.inbound = previous.4;
            return Err(error);
        }
        Ok(())
    }

    /// Persisted MQTT 5 assigned client identifier, if the broker assigned one.
    pub(crate) fn assigned_client_id(&self) -> Option<String> {
        self.assigned_client_id.clone()
    }

    /// Remember the broker-assigned client identifier for later connections and restarts.
    pub(crate) fn set_assigned_client_id(&mut self, client_id: &str) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let previous = self.assigned_client_id.replace(client_id.to_owned());
        if let Err(error) = self.save() {
            self.assigned_client_id = previous;
            return Err(error);
        }
        Ok(())
    }

    /// Saved subscriptions in insertion order.
    pub(crate) fn subscriptions(&self) -> Vec<StoredSubscription> {
        self.subscriptions.clone()
    }

    /// Saved outbound exchanges in insertion order.
    pub(crate) fn outbound(&self) -> Vec<mqtt_session::StoredOutbound> {
        self.outbound.clone()
    }

    /// Saved inbound QoS 2 exchanges in insertion order.
    pub(crate) fn inbound(&self) -> Vec<mqtt_proto::packet::Publish> {
        self.inbound.clone()
    }

    /// Persist a successful subscription, replacing options for the same filter.
    pub(crate) fn set_subscription(
        &mut self,
        filter: TopicFilter,
        options: SubscribeOptions,
    ) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        if let Some(index) = self
            .subscriptions
            .iter()
            .position(|saved| saved.filter == filter)
        {
            if self.subscriptions[index].options == options {
                return Ok(());
            }
            let previous = std::mem::replace(&mut self.subscriptions[index].options, options);
            if let Err(error) = self.save() {
                self.subscriptions[index].options = previous;
                return Err(error);
            }
            return Ok(());
        }
        self.subscriptions
            .push(StoredSubscription { filter, options });
        if let Err(error) = self.save() {
            self.subscriptions.pop();
            return Err(error);
        }
        Ok(())
    }

    /// Remove a successfully unsubscribed filter.
    pub(crate) fn remove_subscription(&mut self, filter: &TopicFilter) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let Some(index) = self
            .subscriptions
            .iter()
            .position(|saved| saved.filter == *filter)
        else {
            return Ok(());
        };
        let removed = self.subscriptions.remove(index);
        if let Err(error) = self.save() {
            self.subscriptions.insert(index, removed);
            return Err(error);
        }
        Ok(())
    }

    /// Loaded offline publications in original queue order.
    pub(crate) fn offline_messages(&self) -> Vec<Message> {
        self.offline.iter().cloned().collect()
    }

    /// Persist a newly accepted offline publication.
    pub(crate) fn push_offline(&mut self, message: &Message) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        self.offline.push_back(message.clone());
        if let Err(error) = self.save() {
            self.offline.pop_back();
            return Err(error);
        }
        Ok(())
    }

    /// Apply a session persistence record for outbound or inbound QoS exchanges.
    pub(crate) fn apply_record(&mut self, record: &PersistRecord) -> io::Result<()> {
        match record {
            PersistRecord::Outbound(state) => self.put_outbound(state),
            PersistRecord::ClearOutbound(pid) => self.clear_outbound(pid.0),
            PersistRecord::Inbound(pid, publish) => self.put_inbound(*pid, publish),
            PersistRecord::ClearInbound(pid) => self.clear_inbound(pid.0),
            _ => Err(io::Error::other("unknown persistence record")),
        }
    }

    /// When CONNACK reports no broker session, move accepted outbound
    /// publications back to the front of the offline queue in original send
    /// order and drop stale inbound QoS 2 exchanges in one atomic checkpoint.
    pub(crate) fn requeue_session_exchanges(&mut self) -> io::Result<()> {
        if self.path.is_none() || (self.outbound.is_empty() && self.inbound.is_empty()) {
            return Ok(());
        }
        let outbound = std::mem::take(&mut self.outbound);
        let inbound = std::mem::take(&mut self.inbound);
        let mut requeued: Vec<_> = outbound
            .iter()
            .map(|state| {
                (
                    state.sequence,
                    Message::new(
                        state.publish.topic.clone(),
                        state.publish.payload.clone(),
                        state.publish.qos,
                    )
                    .retain(state.publish.retain)
                    .properties(state.publish.props.clone()),
                )
            })
            .collect();
        requeued.sort_by_key(|(sequence, _)| *sequence);
        let requeued_len = requeued.len();
        for (_, message) in requeued.into_iter().rev() {
            self.offline.push_front(message);
        }
        if let Err(error) = self.save() {
            for _ in 0..requeued_len {
                self.offline.pop_front();
            }
            self.outbound = outbound;
            self.inbound = inbound;
            return Err(error);
        }
        Ok(())
    }
}
