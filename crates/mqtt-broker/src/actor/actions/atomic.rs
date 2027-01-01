//! Atomic redb action-batch execution: stage durable effects, commit once, then emit wire effects.

use mqtt_codec::MqttCodec;
use mqtt_router::RecipientBuffers;
use mqtt_session::{Action, CloseReason, PersistRecord, Session, SessionNotice};
use tokio_util::codec::FramedWrite;

use super::super::routing::{FanoutPost, expiry_from_props, plan_fanout};
use super::{PublishContext, RetainedBatch};
use crate::broker_shared::BrokerShared;
use crate::error::BrokerError;
use crate::store::publication::{BatchOutcome, DurableBatch, RetainedMode, RetainedOp};
use crate::store::{RetainedLimits, RetainedMessage};

enum PostAction {
    Send(mqtt_proto::Packet),
    Notify(SessionNotice),
    Fanout(FanoutPost),
    Close(CloseReason),
}

/// Execute one action batch as a single durable transaction before any protocol output.
pub(super) async fn apply<W>(
    actions: Vec<Action>,
    context: PublishContext<'_>,
    write: &mut FramedWrite<W, MqttCodec>,
    match_buf: &mut RecipientBuffers,
    session: &mut Session,
) -> Result<Option<CloseReason>, BrokerError>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let PublishContext {
        shared,
        client_id,
        identity,
        acl,
    } = context;
    let mut batch = RetainedBatch::new(&actions);
    let mut durable = DurableBatch::new(client_id);
    let mut post = Vec::new();
    let mut last_delivery = None;
    let mut inbound_puts = 0usize;
    for action in actions {
        match action {
            Action::Send(packet) => post.push(PostAction::Send(packet)),
            Action::Notify(notice) => post.push(PostAction::Notify(notice)),
            Action::Persist(record) => {
                if let PersistRecord::Inbound(_, publish) = &record {
                    inbound_puts += 1;
                    if publish.retain
                        && !batch.deliver_present
                        && let Some(message) = retained_check_message(publish)
                    {
                        durable.retains.push(RetainedOp {
                            topic: publish.topic.clone(),
                            message: Some(message),
                            mode: RetainedMode::CheckOnly,
                            limits: retained_limits(shared),
                        });
                    }
                }
                durable.persists.push(record);
            }
            Action::Deliver(delivery) => {
                let (fanout, post_fanout) = plan_fanout(
                    shared,
                    client_id,
                    identity,
                    &delivery,
                    match_buf,
                    acl,
                    RetainedMode::Required,
                )?;
                durable.retains.extend(fanout.retained);
                durable.offline.extend(fanout.offline);
                last_delivery = Some(delivery);
                post.push(PostAction::Fanout(post_fanout));
            }
            Action::Close(reason) => {
                post.push(PostAction::Close(reason));
                break;
            }
            _ => {}
        }
    }
    let outcome = if durable.is_empty() {
        BatchOutcome::default()
    } else {
        shared.commit_publication_batch(durable).await?
    };
    if !outcome.retained_rejected {
        for _ in 0..inbound_puts {
            crate::metrics::inbound_persisted();
        }
    }
    if outcome.retained_rejected
        && let Some(pid) = batch.pubcomp_pids.first()
        && let Some(delivery) = &last_delivery
    {
        // The session already consumed the pending QoS 2 exchange; keep it armed for retransmit.
        session.restore_inbound(mqtt_proto::Publish {
            topic: delivery.topic.clone(),
            packet_id: Some(*pid),
            qos: delivery.qos,
            dup: false,
            retain: delivery.retain,
            payload: delivery.payload.clone(),
            props: delivery.properties.clone(),
        });
    }
    batch.retained_rejected = outcome.retained_rejected;
    for item in post {
        match item {
            PostAction::Fanout(fanout) => fanout.finish(shared, &outcome),
            PostAction::Send(packet) => batch.execute_send(packet, shared, write).await?,
            PostAction::Notify(notice) => super::record_notice(notice),
            PostAction::Close(reason) => {
                if matches!(
                    reason,
                    CloseReason::ProtocolError
                        | CloseReason::ReceiveMaximumExceeded
                        | CloseReason::TopicAliasInvalid
                ) {
                    crate::metrics::incr_counter("mqtt_protocol_errors_total", &[]);
                }
                return Ok(Some(reason));
            }
        }
    }
    for pid in std::mem::take(&mut batch.rejected_inbound) {
        session.clear_inbound_exchange(pid);
    }
    Ok(None)
}

fn retained_limits(shared: &BrokerShared) -> RetainedLimits {
    RetainedLimits {
        max_entries: shared.config.retained_max_entries,
        max_bytes: shared.config.retained_max_bytes,
    }
}

fn retained_check_message(publish: &mqtt_proto::packet::Publish) -> Option<RetainedMessage> {
    let message = mqtt_proto::Message {
        topic: publish.topic.clone(),
        payload: publish.payload.clone(),
        qos: publish.qos,
        retain: true,
        properties: publish.props.clone(),
    };
    RetainedMessage::from_delivery(&message, expiry_from_props(&publish.props))
}
