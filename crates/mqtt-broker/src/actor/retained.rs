//! Retained-message delivery through the session QoS flow.

use mqtt_codec::MqttCodec;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::TopicFilter;
use mqtt_router::RecipientBuffers;
use mqtt_session::{Action, Event, Session};
use std::sync::Arc;
use std::time::Instant;
use tokio_util::codec::FramedWrite;

use super::actions::apply;
use super::offline::remaining_properties;
use crate::auth::Identity;
use crate::broker_shared::BrokerShared;
use crate::deliver::RoutedPublish;
use crate::error::BrokerError;

/// Bound retained delivery action batches so one durable transaction stays small.
const RETAINED_DELIVERY_BATCH: usize = 64;

/// Retained-delivery context, grouped in a struct to keep `deliver_retained` within Clippy's seven-argument limit and project conventions.
pub(super) struct RetainedCtx<'a> {
    pub session: &'a mut Session,
    pub filter: &'a TopicFilter,
    pub options: &'a SubscribeOptions,
    pub is_new: bool,
    pub identity: &'a Identity,
}

/// Deliver retained messages according to Retain Handling.
pub(super) async fn deliver_retained<W>(
    ctx: &mut RetainedCtx<'_>,
    shared: &Arc<BrokerShared>,
    write: &mut FramedWrite<W, MqttCodec>,
) -> Result<(), BrokerError>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    // Retain Handling: 0 = always send; 1 = send only for a new subscription; 2 = never send.
    match ctx.options.retain_handling {
        2 => return Ok(()),
        1 if !ctx.is_new => return Ok(()),
        _ => {}
    }
    let mut match_buf = RecipientBuffers::new();
    let mut actions = Vec::new();
    let mut pending = 0usize;
    for message in shared.off.matching_retained(ctx.filter).await? {
        let now = Instant::now();
        if message.expiry_at.is_some_and(|at| at <= now) {
            continue;
        }
        let mut routed = RoutedPublish::from_retained(
            &message,
            &ctx.identity.client_id,
            *ctx.options,
            ctx.options.subscription_id.into_iter().collect(),
        );
        routed.msg.properties =
            remaining_properties(&routed.msg.properties, message.expiry_at, now);
        if ctx.session.validate_outbound(&routed.msg).is_err() {
            crate::metrics::incr_counter("mqtt_packet_too_large_dropped_total", &[]);
            continue;
        }
        let message_actions = ctx.session.handle(Event::Send(routed.msg), now);
        let closing = message_actions
            .iter()
            .any(|action| matches!(action, Action::Close(_)));
        actions.extend(message_actions);
        pending += 1;
        if closing || pending >= RETAINED_DELIVERY_BATCH {
            apply_retained_actions(
                std::mem::take(&mut actions),
                ctx.session,
                ctx.identity,
                shared,
                write,
                &mut match_buf,
            )
            .await?;
            pending = 0;
            if closing {
                return Err(BrokerError::Protocol(
                    crate::error::BrokerProtocolError::RetainedDeliveryClosedSession,
                ));
            }
        }
    }
    apply_retained_actions(
        actions,
        ctx.session,
        ctx.identity,
        shared,
        write,
        &mut match_buf,
    )
    .await
}

async fn apply_retained_actions<W>(
    actions: Vec<Action>,
    session: &mut Session,
    identity: &Identity,
    shared: &Arc<BrokerShared>,
    write: &mut FramedWrite<W, MqttCodec>,
    match_buf: &mut RecipientBuffers,
) -> Result<(), BrokerError>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    if actions.is_empty() {
        return Ok(());
    }
    if apply(
        actions,
        shared,
        &identity.client_id,
        identity,
        write,
        match_buf,
        session,
    )
    .await?
    .is_some()
    {
        return Err(BrokerError::Protocol(
            crate::error::BrokerProtocolError::RetainedDeliveryClosedSession,
        ));
    }
    Ok(())
}
