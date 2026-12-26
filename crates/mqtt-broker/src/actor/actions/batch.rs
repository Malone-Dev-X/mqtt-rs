//! Retained-quota state belongs to one ordered action batch.

use mqtt_proto::packet::{PacketId, Publish};
use mqtt_router::RecipientBuffers;
use mqtt_session::session::{Action, PersistRecord, Session};
use std::sync::Arc;

use super::super::persistence::persist;
use super::super::routing::{expiry_from_props, fanout_with_acl};
use super::policy::skip_persist_after_rejection;
use crate::broker_shared::BrokerShared;
use crate::error::BrokerError;

/// Batch-scoped retained-quota state; never leaks into the next action batch.
pub(in crate::actor) struct RetainedBatch {
    pub(in crate::actor) deliver_present: bool,
    pub(in crate::actor) pubcomp_pids: Vec<PacketId>,
    pub(super) retained_rejected: bool,
    pub(super) rejected_inbound: Vec<PacketId>,
}

impl RetainedBatch {
    pub(in crate::actor) fn new(actions: &[Action]) -> Self {
        // A batch carries one publication: QoS 0/1 batches hold the Deliver; a QoS 2 PUBLISH
        // batch holds Persist(Inbound) instead, and the PUBREL batch is recognised by its Pubcomp.
        let deliver_present = actions
            .iter()
            .any(|action| matches!(action, Action::Deliver(_)));
        let pubcomp_pids = actions
            .iter()
            .filter_map(|action| match action {
                Action::Send(mqtt_proto::Packet::Pubcomp(pubcomp)) => Some(pubcomp.packet_id),
                _ => None,
            })
            .collect();
        Self {
            deliver_present,
            pubcomp_pids,
            retained_rejected: false,
            rejected_inbound: Vec::new(),
        }
    }

    pub(super) async fn check_retained(
        &mut self,
        actions: &[Action],
        shared: &Arc<BrokerShared>,
    ) -> Result<(), BrokerError> {
        // Check each retained message's budget once before applying side effects.
        for action in actions {
            let retained = match action {
                Action::Deliver(delivery) if delivery.retain => Some(delivery),
                Action::Persist(PersistRecord::Inbound(_, publish))
                    if publish.retain && !self.deliver_present =>
                {
                    Some(&mqtt_proto::Message {
                        topic: publish.topic.clone(),
                        payload: publish.payload.clone(),
                        qos: publish.qos,
                        retain: true,
                        properties: publish.props.clone(),
                    })
                }
                _ => None,
            };
            if let Some(delivery) = retained
                && let Some(msg) = crate::RetainedMessage::from_delivery(
                    delivery,
                    expiry_from_props(&delivery.properties),
                )
                && let Ok(false) = shared.off.can_set(&delivery.topic, &msg).await
            {
                self.retained_rejected = true;
            }
        }
        Ok(())
    }

    pub(super) async fn execute_deliver(
        &mut self,
        delivery: mqtt_proto::Message,
        context: super::PublishContext<'_>,
        match_buf: &mut RecipientBuffers,
        session: &mut Session,
    ) -> Result<(), BrokerError> {
        let super::PublishContext {
            shared,
            client_id,
            identity,
            acl,
        } = context;
        match fanout_with_acl(shared, client_id, identity, &delivery, match_buf, acl).await {
            Ok(()) => {}
            Err(BrokerError::RetainedQuota) => {
                self.retained_rejected = true;
                // The session already consumed the pending QoS 2 exchange that produced
                // this delivery; re-arm it so a retransmitted PUBREL re-admits it,
                // matching the skipped ClearInbound that keeps the durable record armed.
                if let Some(pid) = self.pubcomp_pids.first() {
                    session.restore_inbound(Publish {
                        topic: delivery.topic.clone(),
                        packet_id: Some(*pid),
                        qos: delivery.qos,
                        dup: false,
                        retain: delivery.retain,
                        payload: delivery.payload.clone(),
                        props: delivery.properties.clone(),
                    });
                }
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    pub(super) async fn execute_persist(
        &self,
        record: PersistRecord,
        shared: &Arc<BrokerShared>,
        client_id: &str,
    ) -> Result<(), BrokerError> {
        // A refused QoS 2 exchange keeps its durable INBOUND record armed for retransmit.
        if skip_persist_after_rejection(self.retained_rejected, &record, &self.pubcomp_pids) {
            return Ok(());
        }
        persist_off_thread(shared, client_id, record).await
    }

    pub(super) async fn finish(
        &mut self,
        session: &mut Session,
        shared: &Arc<BrokerShared>,
        client_id: &str,
    ) -> Result<(), BrokerError> {
        // QoS 2 exchanges whose PUBREC was rewritten to QuotaExceeded: the pending entry and the
        // durable INBOUND record are cleared so a reused packet ID is admitted fresh.
        for pid in std::mem::take(&mut self.rejected_inbound) {
            session.clear_inbound_exchange(pid);
            let record = PersistRecord::ClearInbound(pid);
            persist_off_thread(shared, client_id, record).await?;
        }
        Ok(())
    }
}

async fn persist_off_thread(
    shared: &Arc<BrokerShared>,
    client_id: &str,
    record: PersistRecord,
) -> Result<(), BrokerError> {
    let shared = Arc::clone(shared);
    let off = shared.off.clone();
    let client_id = client_id.to_string();
    off.run(move || persist(shared.as_ref(), &client_id, record))
        .await
}
