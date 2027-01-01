//! Session actions, ticks and decoding failures share the connection's state.

use super::*;

impl ActorState<'_> {
    pub(super) async fn handle_session_packet<W>(
        &mut self,
        event: Event,
        now: Instant,
        write: &mut FramedWrite<W, MqttCodec>,
    ) -> Result<(), BrokerError>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let actions = self.session.handle(event, now);
        self.metrics.update(&self.session);
        self.handle_actions(actions, write).await
    }

    async fn handle_actions<W>(
        &mut self,
        actions: Vec<Action>,
        write: &mut FramedWrite<W, MqttCodec>,
    ) -> Result<(), BrokerError>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        if let Some(reason) = apply_with_acl(
            actions,
            crate::actor::actions::ApplyInput {
                shared: &self.shared,
                client_id: &self.client_id,
                identity: &self.identity,
                acl: &self.acl,
            },
            write,
            &mut self.match_buf,
            &mut self.session,
        )
        .await?
        {
            if self.version == ProtocolVersion::V5
                && let Some(code) = close_reason_code(reason)
            {
                let _ = send_packet(
                    write,
                    Packet::Disconnect(mqtt_proto::Disconnect {
                        reason: code,
                        props: Properties::new(),
                    }),
                )
                .await;
            }
            self.end = reason.into();
            self.closed = true;
        }
        Ok(())
    }

    pub(super) async fn handle_decode_error<W>(
        &mut self,
        error: mqtt_codec::CodecError,
        write: &mut FramedWrite<W, MqttCodec>,
    ) where
        W: tokio::io::AsyncWrite + Unpin,
    {
        if self.version == ProtocolVersion::V5 && !matches!(error, mqtt_codec::CodecError::Io(_)) {
            let reason = error.v5_reason();
            let _ = send_packet(
                write,
                Packet::Disconnect(mqtt_proto::Disconnect {
                    reason,
                    props: Properties::new(),
                }),
            )
            .await;
        }
        if !matches!(error, mqtt_codec::CodecError::Io(_)) {
            crate::metrics::incr_counter("mqtt_protocol_errors_total", &[]);
        }
        debug!(i18n_id = "cli-log-decode", client_id=%self.client_id, error=%error, "decode error");
        self.closed = true;
    }

    pub(super) async fn handle_tick<W>(
        &mut self,
        write: &mut FramedWrite<W, MqttCodec>,
    ) -> Result<(), BrokerError>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let now = Instant::now();
        self.handle_session_packet(Event::Tick, now, write).await
    }
}

fn close_reason_code(reason: CloseReason) -> Option<ReasonCode> {
    match reason {
        CloseReason::Normal => None,
        CloseReason::KeepAliveTimeout => Some(ReasonCode::KeepAliveTimeout),
        CloseReason::ProtocolError => Some(ReasonCode::ProtocolError),
        CloseReason::ReceiveMaximumExceeded => Some(ReasonCode::ReceiveMaximumExceeded),
        CloseReason::TopicAliasInvalid => Some(ReasonCode::TopicAliasInvalid),
        CloseReason::OutboundQueueFull => Some(ReasonCode::QuotaExceeded),
        _ => Some(ReasonCode::UnspecifiedError),
    }
}
