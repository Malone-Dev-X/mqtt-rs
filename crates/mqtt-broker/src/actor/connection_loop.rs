//! Select over inbound packets, connection commands, and protocol ticks.

use futures::{SinkExt, StreamExt};
use mqtt_codec::MqttCodec;
use mqtt_proto::properties::Properties;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::{Packet, ProtocolVersion};
use mqtt_router::RecipientBuffers;
use mqtt_session::{Action, CloseReason, Event, Session};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::{sync::mpsc, time};
use tokio_util::codec::{FramedRead, FramedWrite};
use tracing::debug;

use super::actions::{apply_with_acl, send_packet};
use super::authentication::Reauthentication;
use super::offline::replay_offline;
use super::subscriptions::{handle_subscribe, handle_unsubscribe};
use crate::auth::{Acl, Identity};
use crate::broker_shared::BrokerShared;
use crate::error::BrokerError;
use crate::registry::{ConnCmd, DeliveryConsumer, QueuedPublish};
mod commands;
mod disconnect;
mod inbound;
mod session;

pub(super) struct ConnectionContext<'a> {
    pub shared: Arc<BrokerShared>,
    pub auth: Arc<dyn crate::auth::Authenticator>,
    pub acl: Arc<dyn Acl>,
    pub client_id: String,
    pub identity: Identity,
    pub version: ProtocolVersion,
    pub session_expiry: &'a mut u32,
    pub authentication: Reauthentication,
}

struct ActorState<'a> {
    shared: Arc<BrokerShared>,
    auth: Arc<dyn crate::auth::Authenticator>,
    acl: Arc<dyn Acl>,
    client_id: String,
    identity: Identity,
    version: ProtocolVersion,
    session_expiry: &'a mut u32,
    authentication: Reauthentication,
    session: Session,
    match_buf: RecipientBuffers,
    metrics: crate::metrics::SessionState,
    per_conn_limiter: crate::rate_limit::TokenBucket,
    #[cfg(feature = "redb-store")]
    will_hint: Option<(String, u64, u64)>,
    end: ConnEnd,
    closed: bool,
}

/// Main actor loop.
pub(super) async fn actor_loop<R, W>(
    read: &mut FramedRead<R, MqttCodec>,
    write: &mut FramedWrite<W, MqttCodec>,
    session: Session,
    mut cmd_rx: mpsc::Receiver<ConnCmd>,
    deliveries: DeliveryConsumer,
    context: ConnectionContext<'_>,
) -> Result<ConnEnd, BrokerError>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let ConnectionContext {
        shared,
        auth,
        acl,
        client_id,
        identity,
        version,
        session_expiry,
        authentication,
    } = context;
    let mut state = ActorState {
        shared: Arc::clone(&shared),
        auth,
        acl,
        client_id,
        identity,
        version,
        session_expiry,
        authentication,
        session,
        match_buf: RecipientBuffers::new(),
        metrics: crate::metrics::SessionState::new(),
        per_conn_limiter: crate::rate_limit::TokenBucket::new(
            shared.config.publish_rate_limit_per_conn.unwrap_or(0) as u64,
        ),
        #[cfg(feature = "redb-store")]
        will_hint: None,
        // Abnormal disconnect (peer close, read or protocol error, slow consumer, or takeover)
        // is the default; normal DISCONNECT and server shutdown are handled separately.
        end: ConnEnd::Abnormal,
        closed: false,
    };
    let mut tick = time::interval(Duration::from_secs(1));

    while !state.closed {
        replay_offline(
            &mut state.session,
            &state.shared,
            &state.identity,
            write,
            &mut state.match_buf,
        )
        .await?;
        #[cfg(feature = "redb-store")]
        super::will::dispatch::ack_hint(&state.shared, &mut state.will_hint).await;
        state.metrics.update(&state.session);
        let can_send = state.session.can_send();
        tokio::select! {
            inbound = read.next() => {
                match inbound {
                    Some(Ok(packet)) => state.handle_inbound(packet, write).await?,
                    Some(Err(error)) => state.handle_decode_error(error, write).await,
                    None => state.closed = true,
                }
            }
            cmd = cmd_rx.recv(), if can_send => state.handle_command(cmd, write).await?,
            delivery = deliveries.recv(), if can_send => match delivery {
                Some(queued) => state.handle_delivery(queued, write).await?,
                None => state.closed = true,
            },
            _ = tick.tick() => state.handle_tick(write).await?,
        }
    }

    let _ = write.flush().await;
    Ok(state.end)
}

/// Connection end reason: only `Abnormal` triggers the Will; see ADR-0004.
pub(crate) enum ConnEnd {
    /// Normal client DISCONNECT; suppress the Will.
    Normal,
    /// Abnormal disconnect: peer close, protocol error, KeepAlive timeout, slow consumer, or session takeover; trigger the Will.
    Abnormal,
    /// Graceful server shutdown; suppress the Will.
    ServerShutdown,
}
