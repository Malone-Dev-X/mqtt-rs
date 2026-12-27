//! Packet sending preserves diagnostics fitting and post-send metric timing.

use futures::SinkExt;
use mqtt_codec::MqttCodec;
use mqtt_session::SessionNotice;
use std::sync::Arc;
use tokio_util::codec::FramedWrite;

use super::batch::RetainedBatch;
use super::policy::{rewrite_rejected_ack, skip_send_after_rejection};
use crate::broker_shared::BrokerShared;
use crate::error::BrokerError;
use crate::metrics;

impl RetainedBatch {
    pub(super) async fn execute_send<W>(
        &mut self,
        packet: mqtt_proto::Packet,
        shared: &Arc<BrokerShared>,
        write: &mut FramedWrite<W, MqttCodec>,
    ) -> Result<(), BrokerError>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        // A retained refusal rewrites the negative acknowledgement: PUBACK for QoS 1, PUBREC for QoS 2.
        let rewritten = rewrite_rejected_ack(self.retained_rejected, packet);
        if rewritten.rejected_inbound
            && let mqtt_proto::Packet::Pubrec(rec) = &rewritten.packet
        {
            self.rejected_inbound.push(rec.packet_id);
        }
        // A PUBREL batch whose retained write was refused keeps the exchange pending:
        // no PUBCOMP success, no ClearInbound, and the session entry is re-armed on the
        // Deliver arm above — so a retransmitted PUBREL re-admits the message.
        if skip_send_after_rejection(
            self.retained_rejected,
            &rewritten.packet,
            &self.pubcomp_pids,
        ) {
            return Ok(());
        }
        let publication = match &rewritten.packet {
            mqtt_proto::Packet::Publish(p) => Some((p.qos, p.payload.len() as u64)),
            _ => None,
        };
        // The broker handles SUBSCRIBE/UNSUBSCRIBE directly; the session does not produce SUBACK.
        send_packet(write, rewritten.packet).await?;
        if let Some((qos, bytes)) = publication {
            metrics::publish_sent(qos);
            metrics::bytes_sent(bytes);
            shared
                .sys_messages_sent
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            shared
                .sys_bytes_sent
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }
}

pub(super) fn record_notice(notice: SessionNotice) {
    match notice {
        SessionNotice::Published {
            packet_id: Some(_), ..
        } => {
            metrics::publish_acknowledged();
        }
        SessionNotice::PublishRejected { .. } => {
            metrics::publish_rejected();
        }
        SessionNotice::Published {
            packet_id: None, ..
        }
        | SessionNotice::QuotaExhausted => {}
        _ => {}
    }
}

/// Fit optional diagnostics before the codec enforces the final complete frame.
pub(in crate::actor) async fn send_packet<W: tokio::io::AsyncWrite + Unpin>(
    write: &mut FramedWrite<W, MqttCodec>,
    packet: mqtt_proto::Packet,
) -> Result<(), BrokerError> {
    let codec = write.encoder();
    let packet = mqtt_codec::fit_optional_diagnostics(
        packet,
        codec.version(),
        codec.outbound_max_packet_size(),
    )
    .map_err(|error| BrokerError::Transport(crate::error::BrokerTransportError::Codec(error)))?;
    write
        .send(packet)
        .await
        .map_err(|error| BrokerError::Transport(crate::error::BrokerTransportError::Codec(error)))
}
