//! Connection commands retain shutdown, replay and expiry semantics.

use super::*;

impl ActorState<'_> {
    pub(super) async fn handle_command<W>(
        &mut self,
        command: Option<ConnCmd>,
        write: &mut FramedWrite<W, MqttCodec>,
    ) -> Result<(), BrokerError>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        match command {
            Some(ConnCmd::ReplayStored) => {}
            Some(ConnCmd::ReplayWill {
                key,
                generation,
                version,
            }) => {
                #[cfg(feature = "redb-store")]
                {
                    self.will_hint = Some((key, generation, version));
                }
                #[cfg(not(feature = "redb-store"))]
                {
                    let _ = (key, generation, version);
                }
            }
            Some(ConnCmd::Deliver(queued)) => self.handle_delivery(queued, write).await?,
            Some(ConnCmd::Disconnect(_reason)) => {
                // Session takeover or a slow consumer is abnormal and triggers the Will (ADR-0004/0007).
                self.end = ConnEnd::Abnormal;
                self.closed = true;
            }
            Some(ConnCmd::Shutdown) => {
                if self.version == ProtocolVersion::V5 {
                    let _ = send_packet(
                        write,
                        Packet::Disconnect(mqtt_proto::packet::Disconnect {
                            reason: ReasonCode::ServerShuttingDown,
                            props: Properties::new(),
                        }),
                    )
                    .await;
                }
                self.end = ConnEnd::ServerShutdown;
                self.closed = true;
            }
            None => self.closed = true,
        }
        Ok(())
    }

    pub(super) async fn handle_delivery<W>(
        &mut self,
        queued: QueuedPublish,
        write: &mut FramedWrite<W, MqttCodec>,
    ) -> Result<(), BrokerError>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        if queued.expiry.is_some_and(|at| at <= Instant::now()) {
            return Ok(());
        }
        let rp = queued.into_publish();
        let now = Instant::now();
        if self.session.validate_outbound(&rp.msg).is_err() {
            crate::metrics::incr_counter("mqtt_packet_too_large_dropped_total", &[]);
            return Ok(());
        }
        self.handle_session_packet(Event::Send(rp.msg), now, write)
            .await
    }
}
