//! All typed Python diagnostic adapters render in both languages without fallback.

use super::*;
use crate::callback::{AnyError, parse_qos, to_connection_err, to_runtime_err};
use mqtt_i18n::Language;
use mqtt_proto::{ReasonCode, properties::PropertyId};
use pyo3::prelude::*;

mod causes;
mod nested;

fn chinese(text: &str) -> bool {
    text.chars()
        .any(|ch| ('\u{4e00}'..='\u{9fff}').contains(&ch))
}

#[test]
fn every_typed_protocol_error_has_a_translation() {
    let errors = [
        ProtoError::WildcardInTopicName("a/+".into()),
        ProtoError::InvalidTopicLayer("a/+b".into()),
        ProtoError::InvalidHashPosition("a/#/b".into()),
        ProtoError::InvalidUtf8,
        ProtoError::StringTooLong,
        ProtoError::MalformedVarint,
        ProtoError::ZeroPacketId,
        ProtoError::UnsupportedProtocol {
            name: "MQTT".into(),
            level: 99,
        },
        ProtoError::LegacyMqtt31Rejected,
        ProtoError::ReasonNotAllowed {
            code: 255,
            kind: "SUBACK",
        },
        ProtoError::PropertyNotAllowed(PropertyId::PayloadFormatIndicator),
        ProtoError::DuplicateProperty(PropertyId::PayloadFormatIndicator),
        ProtoError::MalformedProperty(PropertyId::PayloadFormatIndicator),
        ProtoError::ProtocolError(mqtt_proto::ProtocolErrorDetail::TopicLayerLimitExceeded),
        ProtoError::Malformed(mqtt_proto::MalformedErrorDetail::UnknownPacketType),
        ProtoError::ClientIdNotValid,
    ];
    for language in [Language::English, Language::SimplifiedChinese] {
        let localizer = Localizer::new(language);
        for error in &errors {
            let text = proto(&localizer, error);
            assert!(
                !text.is_empty()
                    && !text.contains("internal localization")
                    && !text.contains("{ $")
            );
            assert_eq!(
                chinese(&text),
                language == Language::SimplifiedChinese,
                "{text}"
            );
        }
    }
}

#[test]
fn client_categories_values_and_causes_survive_localization() {
    for language in [Language::English, Language::SimplifiedChinese] {
        let localizer = Localizer::new(language);
        let errors = [
            ClientError::Connect(mqtt_client::ClientConnectError::Opaque(
                "opaque dependency detail".into(),
            )),
            ClientError::Connect(mqtt_client::ClientConnectError::Transport(
                mqtt_transport::TransportError::MissingHost,
            )),
            ClientError::Rejected {
                reason: ReasonCode::NotAuthorized,
            },
            ClientError::UnsupportedByServer {
                reason: ReasonCode::QoSNotSupported,
            },
            ClientError::SubscriptionRejected {
                reason: ReasonCode::NotAuthorized,
            },
            ClientError::SubscriptionTimeout,
            ClientError::UnsubscriptionRejected {
                reason: ReasonCode::NotAuthorized,
            },
            ClientError::UnsubscriptionTimeout,
            ClientError::NotConnected,
            ClientError::OfflineQueueFull { max: 97 },
            ClientError::Io(std::io::Error::other("original I/O detail")),
            ClientError::Proto(ProtoError::WildcardInTopicName("a/+".into())),
            ClientError::Codec(mqtt_client::ClientCodecError::Opaque(
                "opaque codec detail".into(),
            )),
            ClientError::ShuttingDown,
        ];
        for error in errors {
            let original_cause = std::error::Error::source(&error).map(ToString::to_string);
            let rendered = client(&localizer, &error);
            assert_eq!(
                chinese(&rendered),
                language == Language::SimplifiedChinese,
                "{rendered}"
            );
            let exception = to_runtime_err(&localizer, error.into());
            Python::attach(|py| {
                assert!(exception.is_instance_of::<pyo3::exceptions::PyRuntimeError>(py));
                assert_eq!(
                    exception.cause(py).map(|cause| cause.value(py).to_string()),
                    original_cause
                );
            });
        }
        let qos = parse_qos(3);
        assert!(qos.is_err(), "QoS 3 must fail");
        if let Err(qos) = qos {
            let qos: AnyError = qos.into();
            let exception = to_connection_err(&localizer, qos);
            Python::attach(|py| {
                assert!(exception.is_instance_of::<pyo3::exceptions::PyConnectionError>(py));
                assert!(exception.value(py).to_string().contains('3'));
                assert!(exception.cause(py).is_some());
            });
        }
        for id in [
            "py-connect-timeout",
            "py-connected",
            "py-disconnected",
            "py-not-connected",
        ] {
            assert_eq!(
                chinese(&localizer.text(id)),
                language == Language::SimplifiedChinese
            );
        }
    }
}

#[test]
fn publish_rejection_translation_preserves_reason_and_broker_text() {
    for language in [Language::English, Language::SimplifiedChinese] {
        let localizer = Localizer::new(language);
        let rendered = publish_rejected(
            &localizer,
            ReasonCode::NotAuthorized,
            Some("publish denied"),
        );
        assert_eq!(
            chinese(&rendered),
            language == Language::SimplifiedChinese,
            "{rendered}"
        );
        assert!(rendered.contains("0x87"));
        assert!(rendered.contains("publish denied"));
        if language == Language::SimplifiedChinese {
            assert!(!rendered.contains("reason string:"), "{rendered}");
        }
    }
}
