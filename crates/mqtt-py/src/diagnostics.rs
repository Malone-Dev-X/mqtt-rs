//! Typed domain errors are rendered only at the Python presentation boundary.

use mqtt_client::ClientError;
use mqtt_i18n::{Localizer, Value, sanitize_diagnostic};
use mqtt_proto::ProtoError;
use mqtt_proto::reason::ReasonCode;

mod nested;

pub(crate) fn proto(localizer: &Localizer, error: &ProtoError) -> String {
    use ProtoError as E;
    let (id, value) = match error {
        E::WildcardInTopicName(topic) => (
            "py-topic-wildcards",
            Some(format!("{:?}", sanitize_diagnostic(topic))),
        ),
        E::InvalidTopicLayer(topic) => (
            "py-topic-layer",
            Some(format!("{:?}", sanitize_diagnostic(topic))),
        ),
        E::InvalidHashPosition(topic) => (
            "py-topic-hash",
            Some(format!("{:?}", sanitize_diagnostic(topic))),
        ),
        E::InvalidUtf8 => ("py-invalid-utf8", None),
        E::StringTooLong => ("py-string-too-long", None),
        E::MalformedVarint => ("py-malformed-varint", None),
        E::ZeroPacketId => ("py-zero-packet-id", None),
        E::UnsupportedProtocol { name, level } => {
            let name = sanitize_diagnostic(name);
            return localizer.format(
                "py-protocol-name-level",
                &[
                    ("name", Value::Text(&name)),
                    ("level", Value::Number(i64::from(*level))),
                ],
            );
        }
        E::LegacyMqtt31Rejected => ("py-legacy-rejected", None),
        E::ReasonNotAllowed { code, kind } => {
            let kind = sanitize_diagnostic(kind);
            return localizer.format(
                "py-reason-not-allowed",
                &[
                    ("code", Value::Number(i64::from(*code))),
                    ("kind", Value::Text(&kind)),
                ],
            );
        }
        E::PropertyNotAllowed(property) => {
            ("py-property-not-allowed", Some(format!("{property:?}")))
        }
        E::DuplicateProperty(property) => ("py-duplicate-property", Some(format!("{property:?}"))),
        E::MalformedProperty(property) => ("py-malformed-property", Some(format!("{property:?}"))),
        // The typed variant supplies the explanation; the original source retains detail.
        E::ProtocolError(_) => ("py-protocol-error", None),
        E::Malformed(_) => ("py-malformed-packet", None),
        E::ClientIdNotValid => ("py-client-id-invalid", None),
        _ => ("py-protocol-error", None),
    };
    match value {
        Some(value) => {
            let value = sanitize_diagnostic(&value);
            localizer.format(id, &[("value", Value::Text(&value))])
        }
        None => localizer.text(id),
    }
}

fn client(localizer: &Localizer, error: &ClientError) -> String {
    use ClientError as E;
    match error {
        E::Connect(detail) => {
            detail_message(localizer, "py-connect-failed", &connect(localizer, detail))
        }
        E::Rejected { reason } => {
            detail_message(localizer, "py-connection-rejected", &format!("{reason:?}"))
        }
        E::UnsupportedByServer { reason } => detail_message(
            localizer,
            "py-server-feature-unavailable",
            &format!("{reason:?}"),
        ),
        E::SubscriptionRejected { reason } => detail_message(
            localizer,
            "py-subscription-rejected",
            &format!("{reason:?}"),
        ),
        E::SubscriptionTimeout => localizer.text("py-subscription-timeout"),
        E::UnsubscriptionRejected { reason } => detail_message(
            localizer,
            "py-unsubscription-rejected",
            &format!("{reason:?}"),
        ),
        E::UnsubscriptionTimeout => localizer.text("py-unsubscription-timeout"),
        E::ReauthenticationUnavailable => localizer.text("py-reauthentication-unavailable"),
        E::ReauthenticationInProgress => localizer.text("py-reauthentication-in-progress"),
        E::ReauthenticationTimeout => localizer.text("py-reauthentication-timeout"),
        E::ReauthenticationRejected { reason } => detail_message(
            localizer,
            "py-reauthentication-rejected",
            &format!("{reason:?}"),
        ),
        E::ReauthenticationFailed => localizer.text("py-reauthentication-failed"),
        E::NotConnected => localizer.text("py-not-connected"),
        E::OfflineQueueFull { max } => localizer.format(
            "py-offline-queue-full",
            &[("max", Value::Text(&max.to_string()))],
        ),
        E::OutboundQueueFull { max } => localizer.format(
            "py-outbound-queue-full",
            &[("max", Value::Text(&max.to_string()))],
        ),
        E::PacketTooLarge { size, max } => localizer.format(
            "py-packet-too-large",
            &[
                ("size", Value::Text(&size.to_string())),
                ("max", Value::Text(&max.to_string())),
            ],
        ),
        E::Io(detail) => detail_message(localizer, "py-io-error", &detail.to_string()),
        E::Proto(error) => {
            detail_message(localizer, "py-protocol-wrapper", &proto(localizer, error))
        }
        E::Codec(detail) => detail_message(localizer, "py-codec-error", &codec(localizer, detail)),
        E::ShuttingDown => localizer.text("py-shutting-down"),
        E::ProtocolViolation => localizer.text("py-protocol-error"),
        _ => localizer.text("py-protocol-error"),
    }
}

fn connect(localizer: &Localizer, error: &mqtt_client::ClientConnectError) -> String {
    match error {
        mqtt_client::ClientConnectError::Transport(error) => nested::transport(localizer, error),
        mqtt_client::ClientConnectError::Opaque(detail) => sanitize_diagnostic(detail),
        _ => sanitize_diagnostic(&error.to_string()),
    }
}

fn codec(localizer: &Localizer, error: &mqtt_client::ClientCodecError) -> String {
    match error {
        mqtt_client::ClientCodecError::Codec(error) => nested::codec(localizer, error),
        mqtt_client::ClientCodecError::Session(error) => nested::session(localizer, error),
        mqtt_client::ClientCodecError::Opaque(detail) => sanitize_diagnostic(detail),
        _ => sanitize_diagnostic(&error.to_string()),
    }
}

pub(crate) fn detail_message(localizer: &Localizer, id: &str, detail: &str) -> String {
    let detail = sanitize_diagnostic(detail);
    localizer.format(id, &[("detail", Value::Text(&detail))])
}

pub(crate) fn publish_rejected(
    localizer: &Localizer,
    reason: ReasonCode,
    reason_string: Option<&str>,
) -> String {
    let reason = format!("0x{:02X}", reason as u8);
    let detail =
        reason_string.map_or_else(String::new, |s| format!("; {}", sanitize_diagnostic(s)));
    localizer.format(
        "py-publish-rejected",
        &[
            ("reason", Value::Text(&reason)),
            ("detail", Value::Text(&detail)),
        ],
    )
}

pub(crate) fn error(localizer: &Localizer, error: &(dyn std::error::Error + 'static)) -> String {
    if let Some(error) = error.downcast_ref::<ClientError>() {
        client(localizer, error)
    } else if let Some(error) = error.downcast_ref::<super::callback::QosParseErr>() {
        super::localization::qos_message(localizer, "py-invalid-qos", error.value, &error.source)
    } else if let Some(error) = error.downcast_ref::<ProtoError>() {
        proto(localizer, error)
    } else if let Some(error) = error.downcast_ref::<std::io::Error>() {
        detail_message(localizer, "py-io-error", &error.to_string())
    } else {
        // Opaque dependency errors retain their own diagnostic text.
        sanitize_diagnostic(&error.to_string())
    }
}

#[cfg(test)]
mod tests;
