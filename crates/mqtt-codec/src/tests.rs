//! Codec fixtures, included by `#[cfg(test)] mod tests;` in `lib.rs`.
//! Shared imports live here; each `tests/<area>.rs` focuses on one concern.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use crate::{
    CodecError, MqttCodec, decode_bytes, decode_frame, encode_packet, frame_len,
    probe_connect_version, properties_from_bytes, properties_to_bytes,
};
use bytes::{Bytes, BytesMut};
use mqtt_proto::{Packet, ProtocolVersion};
use tokio_util::codec::Decoder;

use bytes::BufMut;
use mqtt_proto::packet::*;
use mqtt_proto::properties::{Properties, Property, UserProperty};
use mqtt_proto::qos::QoS;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::{TopicFilter, TopicName};
use tokio_util::codec::Encoder;

mod boundaries;
mod dialect;
mod encode_families;
mod hot_path;
mod packet_families;
mod standard;

mod coverage;
mod packet_size;
mod proptests;
mod roundtrip;
