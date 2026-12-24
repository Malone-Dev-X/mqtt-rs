//! Complete-packet preflight and fitting at the established connection boundary.

use futures::SinkExt;
use mqtt_proto::Packet;

use super::{ClientError, Connection};

impl Connection {
    pub(crate) fn validate_packet(&self, packet: &Packet) -> Result<(), ClientError> {
        let codec = self.write.encoder();
        let size = mqtt_codec::encoded_packet_len(packet, codec.version())?;
        let max = codec.outbound_max_packet_size();
        if size as u64 > u64::from(max) {
            return Err(ClientError::PacketTooLarge { size, max });
        }
        Ok(())
    }

    pub(crate) async fn send_packet(&mut self, packet: Packet) -> Result<(), ClientError> {
        let codec = self.write.encoder();
        let packet = mqtt_codec::fit_optional_diagnostics(
            packet,
            codec.version(),
            codec.outbound_max_packet_size(),
        )?;
        self.write.send(packet).await?;
        self.session.record_outbound(std::time::Instant::now());
        Ok(())
    }
}
