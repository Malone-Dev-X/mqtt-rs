//! Execute session actions in their original order.

#[cfg(feature = "redb-store")]
mod atomic;
mod batch;
mod policy;
mod send;

use mqtt_codec::MqttCodec;
use mqtt_router::RecipientBuffers;
use mqtt_session::{Action, CloseReason, Session};
use std::sync::Arc;
use tokio_util::codec::FramedWrite;

use crate::auth::Identity;
use crate::broker_shared::BrokerShared;
use crate::error::BrokerError;
use crate::metrics;

pub(super) use batch::RetainedBatch;
#[cfg(test)]
pub(super) use policy::{
    rewrite_rejected_ack, skip_persist_after_rejection, skip_send_after_rejection,
};
use send::record_notice;
pub(super) use send::send_packet;

/// Apply a session action: send, route, store, or close on the writer side; return the close reason (`None` means continue).
pub(super) struct PublishContext<'a> {
    pub(super) shared: &'a Arc<BrokerShared>,
    pub(super) client_id: &'a str,
    pub(super) identity: &'a Identity,
    pub(super) acl: &'a Arc<dyn crate::auth::Acl>,
}

pub(super) struct ApplyInput<'a> {
    pub(super) shared: &'a Arc<BrokerShared>,
    pub(super) client_id: &'a str,
    pub(super) identity: &'a Identity,
    pub(super) acl: &'a Arc<dyn crate::auth::Acl>,
}

pub(super) async fn apply<W>(
    actions: Vec<Action>,
    shared: &Arc<BrokerShared>,
    client_id: &str,
    identity: &Identity,
    write: &mut FramedWrite<W, MqttCodec>,
    match_buf: &mut RecipientBuffers,
    session: &mut Session,
) -> Result<Option<CloseReason>, BrokerError>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let acl = shared.current_acl();
    apply_with_acl(
        actions,
        ApplyInput {
            shared,
            client_id,
            identity,
            acl: &acl,
        },
        write,
        match_buf,
        session,
    )
    .await
}

pub(super) async fn apply_with_acl<W>(
    actions: Vec<Action>,
    input: ApplyInput<'_>,
    write: &mut FramedWrite<W, MqttCodec>,
    match_buf: &mut RecipientBuffers,
    session: &mut Session,
) -> Result<Option<CloseReason>, BrokerError>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let context = PublishContext {
        shared: input.shared,
        client_id: input.client_id,
        identity: input.identity,
        acl: input.acl,
    };
    apply_context(actions, context, write, match_buf, session).await
}

async fn apply_context<W>(
    actions: Vec<Action>,
    context: PublishContext<'_>,
    write: &mut FramedWrite<W, MqttCodec>,
    match_buf: &mut RecipientBuffers,
    session: &mut Session,
) -> Result<Option<CloseReason>, BrokerError>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    #[cfg(feature = "redb-store")]
    if context.shared.recovery_db().is_some() {
        return atomic::apply(actions, context, write, match_buf, session).await;
    }
    let PublishContext {
        shared,
        client_id,
        identity,
        acl,
    } = context;
    let mut batch = RetainedBatch::new(&actions);
    batch.check_retained(&actions, shared).await?;
    for action in actions {
        match action {
            Action::Send(packet) => batch.execute_send(packet, shared, write).await?,
            Action::Deliver(delivery) => {
                batch
                    .execute_deliver(
                        delivery,
                        PublishContext {
                            shared,
                            client_id,
                            identity,
                            acl,
                        },
                        match_buf,
                        session,
                    )
                    .await?;
            }
            Action::Persist(record) => {
                batch.execute_persist(record, shared, client_id).await?;
            }
            Action::Close(reason) => {
                if matches!(
                    reason,
                    CloseReason::ProtocolError
                        | CloseReason::ReceiveMaximumExceeded
                        | CloseReason::TopicAliasInvalid
                ) {
                    metrics::incr_counter("mqtt_protocol_errors_total", &[]);
                }
                return Ok(Some(reason));
            }
            Action::Notify(notice) => record_notice(notice),
            _ => {}
        }
    }
    batch.finish(session, shared, client_id).await?;
    Ok(None)
}
