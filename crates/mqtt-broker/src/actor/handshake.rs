//! CONNECT framing, capability negotiation, and assigned client IDs.

use bytes::{Bytes, BytesMut};
use mqtt_codec::{MqttCodec, probe_connect_version};
use mqtt_proto::packet::Connect;
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_proto::{Packet, ProtocolVersion};
use mqtt_session::{Session, SessionConfig, SessionRole};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::time;
use tokio_util::codec::FramedRead;
use tracing::warn;

use crate::broker_shared::BrokerShared;
use crate::error::{BrokerError, BrokerProtocolError};

pub(super) async fn read_connect<R: AsyncRead + Unpin>(
    mut rd: R,
    connect_timeout: Duration,
    remote: &str,
    max_packet_size: u32,
) -> Result<(FramedRead<R, MqttCodec>, Connect), BrokerError> {
    // The CONNECT variable header includes a Properties section in v5 but not v3, so one codec cannot decode an unknown version.
    // Buffer the first CONNECT frame as raw bytes, detect its protocol level, then decode it with the matching codec (protocol negotiation).
    let mut buf = BytesMut::with_capacity(1024);
    let total = match time::timeout(connect_timeout, async {
        loop {
            // `read_buf` returns `Ok(0)` when the peer closes the connection.
            match rd.read_buf(&mut buf).await {
                Ok(0) => {
                    return Err(BrokerError::Protocol(
                        BrokerProtocolError::PeerClosedBeforeConnect,
                    ));
                }
                Ok(_) => {}
                Err(_) => return Err(BrokerError::Protocol(BrokerProtocolError::PeerReadFailed)),
            }
            // Detect a partial packet by checking its full length after reading the fixed header and variable-byte integer.
            if let Some(total) = mqtt_codec::frame_len(&buf) {
                if total as u64 > u64::from(max_packet_size) {
                    return Err(BrokerError::Protocol(
                        BrokerProtocolError::ConnectFrameTooLarge,
                    ));
                }
                if buf.len() >= total {
                    return Ok(total);
                }
            }
            if buf.len() as u64 > u64::from(max_packet_size) {
                return Err(BrokerError::Protocol(
                    BrokerProtocolError::ConnectFrameTooLarge,
                ));
            }
        }
    })
    .await
    {
        Ok(Ok(n)) => n,
        Ok(Err(error)) => {
            warn!(
                i18n_id = "cli-log-handshake-read",
                remote, "handshake read failed"
            );
            return Err(error);
        }
        Err(_) => {
            warn!(
                i18n_id = "cli-log-handshake-read",
                remote, "handshake read failed"
            );
            return Err(BrokerError::Protocol(
                BrokerProtocolError::ConnectTimeoutOrMalformed,
            ));
        }
    };

    // Decode the first CONNECT packet after detecting its version (v5 CONNECT includes Properties; v3 does not).
    let Some(version) = probe_connect_version(&buf[..total]) else {
        let error = if recognized_connect_protocol_name(&buf[..total]) {
            BrokerProtocolError::UnsupportedProtocolVersion
        } else {
            BrokerProtocolError::UnprobeableConnect
        };
        return Err(BrokerError::Protocol(error));
    };
    let mut first_bytes: Bytes = buf.split_to(total).freeze();
    let connect = match mqtt_codec::decode_bytes(&mut first_bytes, version) {
        Ok(Some(Packet::Connect(c))) => c,
        _ => {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::MalformedConnectFrame,
            ));
        }
    };
    let version = connect.protocol_version;
    tracing::debug!(i18n_id = "cli-log-connect-decoded", remote, version=?version, "decoded CONNECT");

    // Return remaining bytes to the read buffer; decode subsequent packets with the negotiated codec.
    let read_codec = MqttCodec::new(version, max_packet_size);
    let mut read = FramedRead::new(rd, read_codec);
    if !buf.is_empty() {
        read.read_buffer_mut().unsplit(buf);
    }
    Ok((read, connect))
}

/// Whether a complete CONNECT frame names a protocol family whose level is unsupported.
/// `probe_connect_version` already failed, so a recognized name with a different level gets
/// an UnsupportedProtocolVersion CONNACK instead of a silent close.
fn recognized_connect_protocol_name(frame: &[u8]) -> bool {
    if frame.first().map(|byte| byte >> 4) != Some(mqtt_proto::PacketKind::Connect as u8) {
        return false;
    }
    let mut pos = 1;
    let mut varint_complete = false;
    for _ in 0..4 {
        let Some(&byte) = frame.get(pos) else {
            return false;
        };
        pos += 1;
        if byte & 0x80 == 0 {
            varint_complete = true;
            break;
        }
    }
    if !varint_complete {
        return false;
    }
    let Some(length) = frame.get(pos..pos + 2) else {
        return false;
    };
    let name_len = usize::from(u16::from_be_bytes([length[0], length[1]]));
    pos += 2;
    let Some(name_end) = pos.checked_add(name_len) else {
        return false;
    };
    // Require the level byte after the name so truncated frames stay unprobeable.
    if name_end >= frame.len() {
        return false;
    }
    matches!(&frame[pos..name_end], b"MQTT" | b"MQIsdp")
}

pub(super) fn connack_properties(
    shared: &BrokerShared,
    connect: &Connect,
    assigned_client_id: bool,
    client_id: &str,
) -> Properties {
    // In MQTT 5, advertise the local Receive Maximum (bidirectional flow control) and Topic Alias Maximum (ADR-0017) in CONNACK.
    if connect.protocol_version == ProtocolVersion::V5 {
        let mut p = Properties::new();
        let _ = p.insert(Property::MaximumPacketSize(shared.config.max_packet_size));
        if p.insert(Property::ReceiveMaximum(shared.config.receive_maximum))
            .is_err()
        {
            warn!(
                i18n_id = "cli-log-duplicate-receive",
                "duplicate Receive Maximum property in CONNACK"
            );
        }
        if shared.config.topic_alias_max > 0
            && p.insert(Property::TopicAliasMaximum(shared.config.topic_alias_max))
                .is_err()
        {
            warn!(
                i18n_id = "cli-log-duplicate-alias",
                "duplicate Topic Alias Maximum property in CONNACK"
            );
        }
        if assigned_client_id {
            // Return the Assigned Client Identifier when the server assigns an ID.
            let _ = p.insert(Property::AssignedClientIdentifier(client_id.to_owned()));
        }
        // A successful CONNACK must confirm the CONNECT authentication method.
        if let Some(method) = connect.props.get(PropertyId::AuthenticationMethod) {
            let _ = p.insert(method.clone());
        }
        p
    } else {
        Properties::new()
    }
}

/// Process-wide connection counter used to assign unique IDs to empty client_id values.
static CLIENT_ID_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Generate a unique ID for an empty client_id: `mqtt-rs-<seq>-<remote port>`.
///
/// The counter guarantees uniqueness within the process; the remote port is included for readability only.
#[must_use]
pub(super) fn assign_client_id(remote: &str) -> String {
    let seq = CLIENT_ID_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let port = remote.rsplit(':').next().unwrap_or("0");
    format!("mqtt-rs-{seq}-{port}")
}

pub(super) fn build_session(shared: &BrokerShared, connect: &Connect) -> Session {
    let mut cfg = SessionConfig::new(SessionRole::Server);
    cfg.protocol_version = connect.protocol_version;
    cfg.keep_alive = Duration::from_secs(u64::from(connect.keep_alive));
    // Local (server) inbound quota, advertised to the client in CONNACK.
    cfg.receive_maximum = shared.config.receive_maximum;
    cfg.max_outbound_entries = shared.config.max_outbound_entries;
    cfg.max_outbound_bytes = shared.config.outbound_queue_max_bytes;
    // The client's Receive Maximum limits our outbound quota in MQTT 5; the default is 65535.
    let client_recv_max = connect
        .props
        .get(PropertyId::ReceiveMaximum)
        .and_then(|p| match p {
            Property::ReceiveMaximum(v) => Some(*v),
            _ => None,
        })
        .unwrap_or(u16::MAX);
    cfg.send_quota = shared.config.receive_maximum.min(client_recv_max);
    // Each side advertises the limit it accepts; the two directions need not match.
    if connect.protocol_version == ProtocolVersion::V5 {
        if let Some(Property::MaximumPacketSize(max)) =
            connect.props.get(PropertyId::MaximumPacketSize)
        {
            cfg.max_packet_size = *max;
        }
        cfg.inbound_topic_alias_max = shared.config.topic_alias_max;
        if let Some(Property::TopicAliasMaximum(max)) =
            connect.props.get(PropertyId::TopicAliasMaximum)
        {
            cfg.topic_alias_max = *max;
        }
    }
    Session::new(cfg)
}
