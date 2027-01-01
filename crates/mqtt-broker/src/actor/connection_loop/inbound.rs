//! Inbound dispatch preserves authentication and publication admission order.

use super::*;

impl ActorState<'_> {
    pub(super) async fn handle_inbound<W>(
        &mut self,
        packet: Packet,
        write: &mut FramedWrite<W, MqttCodec>,
    ) -> Result<(), BrokerError>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let now = Instant::now();
        self.session.record_inbound(now);
        // The broker handles SUBSCRIBE/UNSUBSCRIBE directly; the session does not produce SUBACK.
        match packet {
            Packet::Disconnect(disconnect) => {
                self.end =
                    disconnect::received(disconnect, self.version, self.session_expiry, write)
                        .await;
                self.closed = true;
            }
            Packet::Subscribe(sub) => {
                handle_subscribe(
                    &mut self.session,
                    &self.shared,
                    &self.client_id,
                    &self.identity,
                    sub,
                    write,
                    &self.acl,
                )
                .await?;
            }
            Packet::Unsubscribe(unsub) => {
                handle_unsubscribe(&self.shared, &self.client_id, self.version, unsub, write)
                    .await?;
            }
            Packet::Auth(auth) => {
                let do_close = match self
                    .authentication
                    .handle(&self.auth, &self.identity, &auth, write)
                    .await
                {
                    Ok(close) => close,
                    Err(error) => {
                        debug!(i18n_id = "cli-log-auth-write", error = %error, "auth write failed");
                        true
                    }
                };
                if do_close {
                    self.closed = true;
                }
            }
            Packet::Publish(publish) => self.handle_publish(publish, now, write).await?,
            other => {
                self.handle_session_packet(Event::Inbound(other), now, write)
                    .await?
            }
        }
        Ok(())
    }

    async fn handle_publish<W>(
        &mut self,
        publish: mqtt_proto::packet::Publish,
        now: Instant,
        write: &mut FramedWrite<W, MqttCodec>,
    ) -> Result<(), BrokerError>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        if publish
            .props
            .get(mqtt_proto::properties::PropertyId::SubscriptionIdentifier)
            .is_some()
        {
            // Subscription Identifiers are server-to-client only; a client PUBLISH
            // carrying one is a protocol error and must not reach routing or storage.
            if self.version == ProtocolVersion::V5 {
                let _ = send_packet(
                    write,
                    Packet::Disconnect(mqtt_proto::packet::Disconnect {
                        reason: ReasonCode::ProtocolError,
                        props: Properties::new(),
                    }),
                )
                .await;
            }
            crate::metrics::incr_counter("mqtt_protocol_errors_total", &[]);
            debug!(
                client_id = %self.client_id,
                "client PUBLISH contained a Subscription Identifier property"
            );
            self.closed = true;
            return Ok(());
        }
        // Ingress rate limit: drop over-budget PUBLISH (fire-and-forget).
        let per_conn_ok = self.per_conn_limiter.try_acquire(now);
        let global_ok = if self.shared.config.publish_rate_limit_global.unwrap_or(0) == 0 {
            true
        } else {
            self.shared
                .publish_rate_limiter
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .try_acquire(now)
        };
        if !(per_conn_ok && global_ok) {
            crate::metrics::publish_rate_limited(per_conn_ok);
            // No delivery, no ack: the sender retransmits (QoS1/2) or
            // simply loses the message (QoS0).
            return Ok(());
        }
        if !publish.topic.as_str().is_empty() {
            if crate::sys_topic::is_reserved_topic(publish.topic.as_str()) {
                // `$SYS` is broker-owned: acknowledge rejection without touching session
                // exchanges, retained storage, or routing.
                return self.reject_publish(&publish, write).await;
            }
            if self.acl.allow_publish_topic(&self.identity, &publish.topic)
                == crate::auth::AclDecision::Deny
            {
                debug!(client_id = %self.client_id, topic = %publish.topic, "publish denied by ACL");
                return self.reject_publish(&publish, write).await;
            }
        }
        // Empty topics are Topic Alias placeholders; authorization runs after the session
        // resolves the alias to the real topic in `prepare_with_acl`.
        self.handle_session_packet(Event::Inbound(Packet::Publish(publish)), now, write)
            .await
    }

    async fn reject_publish<W>(
        &self,
        publish: &mqtt_proto::packet::Publish,
        write: &mut FramedWrite<W, MqttCodec>,
    ) -> Result<(), BrokerError>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        // MQTT 5 reports NotAuthorized; MQTT 3 has no negative PUBLISH acknowledgement.
        let reason = if self.version == ProtocolVersion::V5 {
            ReasonCode::NotAuthorized
        } else {
            ReasonCode::Success
        };
        match (publish.qos, publish.packet_id) {
            (mqtt_proto::QoS::AtLeastOnce, Some(packet_id)) => {
                send_packet(
                    write,
                    Packet::Puback(mqtt_proto::packet::Puback {
                        packet_id,
                        reason,
                        props: Properties::new(),
                    }),
                )
                .await?;
            }
            (mqtt_proto::QoS::ExactlyOnce, Some(packet_id)) => {
                send_packet(
                    write,
                    Packet::Pubrec(mqtt_proto::packet::Pubrec {
                        packet_id,
                        reason,
                        props: Properties::new(),
                    }),
                )
                .await?;
            }
            _ => {}
        }
        Ok(())
    }
}
