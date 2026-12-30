//! Queue byte ownership is released on dequeue or when the connection is dropped.

use crate::deliver::RoutedPublish;

/// Byte charge for one queued online delivery, matching the post-routing queue budget.
pub(crate) fn queued_bytes(publish: &RoutedPublish) -> Option<usize> {
    Some(
        publish
            .msg
            .buffered_size()
            .saturating_add(publish.client_id.len())
            .saturating_add(
                publish
                    .sub_ids
                    .len()
                    .saturating_mul(core::mem::size_of::<u32>()),
            ),
    )
}

#[derive(Debug)]
/// Publication awaiting a connection actor, owning its byte and metric charges.
pub struct QueuedPublish {
    pub(crate) publish: RoutedPublish,
    pub(crate) _bytes: tokio::sync::OwnedSemaphorePermit,
    pub(crate) _metrics: crate::metrics::QueueCharge,
    pub(crate) expiry: Option<std::time::Instant>,
}

impl QueuedPublish {
    pub(crate) fn into_publish(self) -> RoutedPublish {
        self.into_publish_at(std::time::Instant::now())
    }

    pub(crate) fn into_publish_at(mut self, now: std::time::Instant) -> RoutedPublish {
        if self.expiry.is_none() {
            return self.publish;
        }
        self.publish.msg.properties = crate::actor::offline::remaining_properties(
            &self.publish.msg.properties,
            self.expiry,
            now,
        );
        self.publish
    }
}
