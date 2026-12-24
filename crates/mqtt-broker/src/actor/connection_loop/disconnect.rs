use super::*;
use mqtt_proto::{Disconnect, Property, PropertyId};

impl From<CloseReason> for ConnEnd {
    fn from(reason: CloseReason) -> Self {
        match reason {
            CloseReason::Normal => Self::Normal,
            _ => Self::Abnormal,
        }
    }
}

pub(super) async fn received<W: tokio::io::AsyncWrite + Unpin>(
    disconnect: Disconnect,
    version: ProtocolVersion,
    session_expiry: &mut u32,
    write: &mut FramedWrite<W, MqttCodec>,
) -> ConnEnd {
    if version == ProtocolVersion::V5
        && let Some(Property::SessionExpiryInterval(interval)) =
            disconnect.props.get(PropertyId::SessionExpiryInterval)
    {
        // DISCONNECT cannot turn a zero-expiry CONNECT into a persistent session.
        if *session_expiry == 0 && *interval > 0 {
            crate::metrics::incr_counter("mqtt_protocol_errors_total", &[]);
            let _ = send_packet(
                write,
                Packet::Disconnect(Disconnect {
                    reason: ReasonCode::ProtocolError,
                    props: Properties::new(),
                }),
            )
            .await;
            return ConnEnd::Abnormal;
        }
        *session_expiry = *interval;
    }
    if disconnect.reason == ReasonCode::DisconnectWithWill {
        ConnEnd::Abnormal
    } else {
        ConnEnd::Normal
    }
}
