//! mqtt-codec: zero-copy MQTT 3.1/3.1.1/5.0 framing (tokio-util Codec).
//!
//! - [`MqttCodec`]: tokio-util `Encoder<Packet>` + `Decoder`, dispatched by negotiated version.
//! - Enforces Maximum Packet Size (configurable, default 1 MiB, protocol limit 256 MiB).
//! - Partial frames return `Ok(None)` and `reserve`; malformed frames return typed [`CodecError`], never panic.
//! - No unsafe in the core.
//!
//! This crate forbids unsafe: `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod dialect;

pub mod decode;
pub mod encode;
pub mod error;
mod limits;

pub use decode::{
    MAX_REMAINING_LENGTH, decode_bytes, decode_frame, frame_len, probe_connect_version,
    properties_from_bytes,
};
pub use encode::{encode_packet, encoded_packet_len, properties_to_bytes};
pub use error::CodecError;
pub use limits::fit_optional_diagnostics;

use bytes::BytesMut;
use mqtt_proto::{Packet, ProtocolVersion};
use tokio_util::codec::{Decoder, Encoder};

/// Default Maximum Packet Size (1 MiB, SSOT = `mqtt_proto::DEFAULT_MAX_PACKET_SIZE`).
pub use mqtt_proto::DEFAULT_MAX_PACKET_SIZE;

/// Connection codec holding the negotiated version and Maximum Packet Size.
#[derive(Debug, Clone)]
pub struct MqttCodec {
    version: ProtocolVersion,
    max_packet_size: u32,
    outbound_max_packet_size: u32,
}

impl MqttCodec {
    /// Create a codec for `version` with the given inbound Maximum Packet Size limit;
    /// outbound framing starts unrestricted until negotiated.
    #[must_use]
    pub const fn new(version: ProtocolVersion, max_packet_size: u32) -> Self {
        Self {
            version,
            max_packet_size,
            outbound_max_packet_size: u32::MAX,
        }
    }

    /// Use the default 1 MiB limit.
    #[must_use]
    pub const fn with_default_limit(version: ProtocolVersion) -> Self {
        Self {
            version,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            outbound_max_packet_size: u32::MAX,
        }
    }

    /// Return the negotiated protocol version.
    #[must_use]
    pub const fn version(&self) -> ProtocolVersion {
        self.version
    }

    /// Set the peer's complete-frame receive limit independently of the local decoder.
    pub fn set_outbound_max_packet_size(&mut self, max: u32) {
        self.outbound_max_packet_size = max;
    }

    /// Peer's complete-frame receive limit for this connection.
    #[must_use]
    pub const fn outbound_max_packet_size(&self) -> u32 {
        self.outbound_max_packet_size
    }
}

impl Decoder for MqttCodec {
    type Item = Packet;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        decode_frame(src, self.version, self.max_packet_size)
    }
}

impl Encoder<Packet> for MqttCodec {
    type Error = CodecError;

    fn encode(&mut self, item: Packet, dst: &mut BytesMut) -> Result<(), Self::Error> {
        encode::encode_packet_with_limit(&item, self.version, dst, self.outbound_max_packet_size)
    }
}

#[cfg(test)]
mod tests;
