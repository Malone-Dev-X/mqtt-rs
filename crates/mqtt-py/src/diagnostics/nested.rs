//! Typed nested codec, session, and transport messages for Python diagnostics.

use mqtt_i18n::{Localizer, Value, sanitize_diagnostic};

use super::{detail_message, proto};

pub(super) fn codec(localizer: &Localizer, error: &mqtt_codec::CodecError) -> String {
    use mqtt_codec::CodecError as E;
    match error {
        E::MalformedRemainingLength => localizer.text("py-malformed-varint"),
        E::PacketTooLarge { size, max } => localizer.format(
            "py-packet-too-large",
            &[
                ("size", Value::Text(&size.to_string())),
                ("max", Value::Text(&max.to_string())),
            ],
        ),
        E::InvalidFlags { flags, kind } => localizer.format(
            "py-invalid-flags",
            &[("detail", Value::Text(&format!("0b{flags:04b} ({kind:?})")))],
        ),
        E::Truncated => localizer.text("py-truncated"),
        E::Proto(error) => proto(localizer, error),
        E::Io(error) => detail_message(localizer, "py-io-error", &error.to_string()),
        _ => detail_message(localizer, "py-codec-error", &error.to_string()),
    }
}

pub(super) fn session(localizer: &Localizer, error: &mqtt_session::SessionError) -> String {
    use mqtt_session::SessionError as E;
    match error {
        E::Proto(error) => proto(localizer, error),
        E::PacketIdNotInFlight(id) => localizer.format(
            "py-packet-id-not-in-flight",
            &[("detail", Value::Text(&id.get().to_string()))],
        ),
        E::ReceiveMaximumExceeded { quota } => localizer.format(
            "py-receive-maximum-exceeded",
            &[("detail", Value::Text(&quota.to_string()))],
        ),
        E::OutboundQueueFull => localizer.text("py-session-outbound-full"),
        E::PacketTooLarge { size, max } => localizer.format(
            "py-packet-too-large",
            &[
                ("size", Value::Text(&size.to_string())),
                ("max", Value::Text(&max.to_string())),
            ],
        ),
        E::PacketIdInUse(id) => localizer.format(
            "py-packet-id-in-use",
            &[("detail", Value::Text(&id.get().to_string()))],
        ),
        E::QosEscalation {
            delivered,
            subscribed,
        } => localizer.format(
            "py-qos-escalation",
            &[(
                "detail",
                Value::Text(&format!("{delivered:?}/{subscribed:?}")),
            )],
        ),
        E::ProtocolError(detail) => detail_message(localizer, "py-session-protocol", detail),
        _ => detail_message(localizer, "py-session-protocol", &error.to_string()),
    }
}

pub(super) fn transport(localizer: &Localizer, error: &mqtt_transport::TransportError) -> String {
    use mqtt_transport::TransportError as E;
    match error {
        E::MissingHost => localizer.text("py-missing-host"),
        E::MissingPort => localizer.text("py-missing-port"),
        E::UnsupportedScheme(detail) => detail_message(localizer, "py-unsupported-scheme", detail),
        E::InvalidUri(detail) => detail_message(localizer, "py-invalid-uri", detail),
        E::TlsConfig(error) => tls_config(localizer, error),
        E::TlsMaterial(error) => detail_message(localizer, "py-tls-material", &error.to_string()),
        E::WsSubprotocol(detail) => detail_message(localizer, "py-ws-subprotocol", detail),
        E::Connect(detail) => detail_message(localizer, "py-connect-detail", detail),
        E::Listen(detail) => detail_message(localizer, "py-listen-detail", detail),
        E::Io(error) => detail_message(localizer, "py-io-error", &error.to_string()),
        _ => sanitize_diagnostic(&error.to_string()),
    }
}

fn tls_config(localizer: &Localizer, error: &mqtt_transport::TlsConfigError) -> String {
    use mqtt_transport::TlsConfigError as E;
    localizer.text(match error {
        E::MissingCertificate => "py-tls-missing-certificate",
        E::EmptyCertificate => "py-tls-empty-certificate",
        E::NoCertificates => "py-tls-no-certificates",
        E::MissingPrivateKey => "py-tls-missing-key",
        E::EmptyPrivateKey => "py-tls-empty-key",
        E::NoPrivateKey => "py-tls-no-key",
        E::EmptyCa => "py-tls-empty-ca",
        E::NoCaCertificates => "py-tls-no-ca",
        E::EmptyClientCa => "py-tls-empty-client-ca",
        E::NoClientCaCertificates => "py-tls-no-client-ca",
        _ => "py-protocol-error",
    })
}
