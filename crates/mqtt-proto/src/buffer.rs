//! Shared data-byte accounting for buffers; allocator overhead and spare capacity are excluded.

use crate::packet::Publish;
use crate::{Message, Properties, Property};

fn property_bytes(properties: &Properties) -> usize {
    properties.iter().fold(0usize, |total, property| {
        let dynamic = match property {
            Property::ContentType(s)
            | Property::ResponseTopic(s)
            | Property::AssignedClientIdentifier(s)
            | Property::AuthenticationMethod(s)
            | Property::ResponseInformation(s)
            | Property::ServerReference(s)
            | Property::ReasonString(s) => s.len(),
            Property::CorrelationData(bytes) | Property::AuthenticationData(bytes) => bytes.len(),
            Property::UserProp(pair) => pair.key.len().saturating_add(pair.value.len()),
            _ => 0,
        };
        total
            .saturating_add(core::mem::size_of::<Property>())
            .saturating_add(dynamic)
    })
}

impl Message {
    /// Held data bytes, including the message, topic, payload, and property values.
    #[must_use]
    pub fn buffered_size(&self) -> usize {
        core::mem::size_of::<Self>()
            .saturating_add(self.topic.as_str().len())
            .saturating_add(self.payload.len())
            .saturating_add(property_bytes(&self.properties))
    }
}

impl Publish {
    /// Same budget charge as its application message, independent of wire aliases and packet IDs.
    #[must_use]
    pub fn buffered_size(&self) -> usize {
        core::mem::size_of::<Message>()
            .saturating_add(self.topic.as_str().len())
            .saturating_add(self.payload.len())
            .saturating_add(property_bytes(&self.props))
    }
}
