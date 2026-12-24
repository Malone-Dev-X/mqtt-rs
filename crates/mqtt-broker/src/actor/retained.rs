//! Retained-message delivery through the session QoS flow.

use mqtt_codec::MqttCodec;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::TopicFilter;
use mqtt_router::RecipientBuffers;
use mqtt_session::session::{Event, Session};
use std::sync::Arc;
use std::time::Instant;
use tokio_util::codec::FramedWrite;

use super::actions::apply;
use super::offline::remaining_properties;
use crate::auth::Identity;
use crate::broker_shared::BrokerShared;
use crate::deliver::RoutedPublish;
use crate::error::BrokerError;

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
        let actions = ctx.session.handle(Event::Send(routed.msg), now);
        if apply(
            actions,
            shared,
            &ctx.identity.client_id,
            ctx.identity,
            write,
            &mut match_buf,
            ctx.session,
        )
        .await?
        .is_some()
        {
            return Err(BrokerError::Protocol(
                crate::error::BrokerProtocolError::RetainedDeliveryClosedSession,
            ));
        }
    }
    Ok(())
}
