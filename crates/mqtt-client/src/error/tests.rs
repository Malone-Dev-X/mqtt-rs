use std::error::Error;

use mqtt_proto::{PacketId, PacketKind, QoS};

use super::*;

fn has_source<T: Error + 'static>(error: &ClientError) -> bool {
    let mut source = error.source();
    while let Some(current) = source {
        if current.downcast_ref::<T>().is_some() {
            return true;
        }
        source = current.source();
    }
    false
}

#[test]
fn codec_conversion_retains_non_special_codec_variants() {
    let errors = [
        mqtt_codec::CodecError::MalformedRemainingLength,
        mqtt_codec::CodecError::InvalidFlags {
            flags: 0b1111,
            kind: PacketKind::Connect,
        },
        mqtt_codec::CodecError::Truncated,
    ];

    for source in errors {
        let error = ClientError::from(source);
        assert!(matches!(
            error,
            ClientError::Codec(ClientCodecError::Codec(_))
        ));
        assert!(has_source::<mqtt_codec::CodecError>(&error));
    }
}

#[test]
fn codec_conversion_keeps_special_top_level_categories() {
    let error = ClientError::from(mqtt_codec::CodecError::Proto(
        mqtt_proto::ProtoError::InvalidUtf8,
    ));
    assert!(matches!(
        error,
        ClientError::Proto(mqtt_proto::ProtoError::InvalidUtf8)
    ));

    let error = ClientError::from(mqtt_codec::CodecError::Io(std::io::Error::new(
        std::io::ErrorKind::BrokenPipe,
        "injected",
    )));
    assert!(
        matches!(error, ClientError::Io(error) if error.kind() == std::io::ErrorKind::BrokenPipe)
    );

    let error = ClientError::from(mqtt_codec::CodecError::PacketTooLarge { size: 42, max: 16 });
    assert!(matches!(
        error,
        ClientError::PacketTooLarge { size: 42, max: 16 }
    ));
}

#[test]
fn session_conversion_retains_non_special_session_variants() {
    let errors = [
        mqtt_session::SessionError::PacketIdNotInFlight(PacketId(7)),
        mqtt_session::SessionError::ReceiveMaximumExceeded { quota: 4 },
        mqtt_session::SessionError::OutboundQueueFull,
        mqtt_session::SessionError::PacketIdInUse(PacketId(9)),
        mqtt_session::SessionError::QosEscalation {
            delivered: QoS::ExactlyOnce,
            subscribed: QoS::AtMostOnce,
        },
        mqtt_session::SessionError::ProtocolError("injected"),
    ];

    for source in errors {
        let error = ClientError::from(source);
        assert!(matches!(
            error,
            ClientError::Codec(ClientCodecError::Session(_))
        ));
        assert!(has_source::<mqtt_session::SessionError>(&error));
    }
}

#[test]
fn session_conversion_keeps_special_top_level_categories() {
    let error = ClientError::from(mqtt_session::SessionError::Proto(
        mqtt_proto::ProtoError::InvalidUtf8,
    ));
    assert!(matches!(
        error,
        ClientError::Proto(mqtt_proto::ProtoError::InvalidUtf8)
    ));

    let error = ClientError::from(mqtt_session::SessionError::PacketTooLarge { size: 42, max: 16 });
    assert!(matches!(
        error,
        ClientError::PacketTooLarge { size: 42, max: 16 }
    ));
}

#[test]
fn connection_conversion_retains_transport_error() {
    let error = ClientError::from(mqtt_transport::TransportError::MissingHost);
    assert!(matches!(
        error,
        ClientError::Connect(ClientConnectError::Transport(_))
    ));
    assert!(has_source::<mqtt_transport::TransportError>(&error));
}

#[test]
fn opaque_details_do_not_fabricate_sources() {
    let error = ClientError::Codec(ClientCodecError::Opaque("opaque codec detail".into()));
    assert!(error.source().is_some());
    assert!(error.source().and_then(Error::source).is_none());

    let error = ClientError::Connect(ClientConnectError::Opaque("opaque connect detail".into()));
    assert!(error.source().is_some());
    assert!(error.source().and_then(Error::source).is_none());
}
