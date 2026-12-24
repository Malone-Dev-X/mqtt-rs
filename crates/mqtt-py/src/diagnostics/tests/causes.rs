use super::*;
use std::error::Error;

#[test]
fn python_exceptions_redact_every_visible_cause_and_keep_the_chain_order()
-> Result<(), Box<dyn Error>> {
    let credential = ["sample", "_credential"].concat();
    for language in [Language::English, Language::SimplifiedChinese] {
        let localizer = Localizer::new(language);
        for connection in [false, true] {
            let raw =
                format!("certificate invalid; password={credential}; mqtt://u:{credential}@host");
            let source = std::io::Error::other(raw.clone());
            let error = ClientError::from(mqtt_transport::TransportError::TlsMaterial(Box::new(
                source,
            )));
            let mut source = error.source();
            let mut depth = 0;
            while let Some(cause) = source {
                assert!(cause.to_string().contains(&credential));
                depth += 1;
                source = cause.source();
            }
            assert_eq!(depth, 3);
            let exception = if connection {
                to_connection_err(&localizer, error.into())
            } else {
                to_runtime_err(&localizer, error.into())
            };
            Python::attach(|py| -> PyResult<()> {
                assert_eq!(
                    exception.is_instance_of::<pyo3::exceptions::PyConnectionError>(py),
                    connection
                );
                assert!(exception.value(py).to_string().contains("REDACTED"));
                assert!(!exception.value(py).to_string().contains(&credential));
                let mut cause = exception.cause(py);
                let mut messages = Vec::new();
                while let Some(error) = cause {
                    assert!(error.is_instance_of::<pyo3::exceptions::PyRuntimeError>(py));
                    let text = error.value(py).to_string();
                    assert!(!text.contains(&credential));
                    assert!(text.contains("certificate invalid"));
                    messages.push(text);
                    cause = error.cause(py);
                }
                assert_eq!(messages.len(), depth);
                assert!(
                    messages
                        .last()
                        .is_some_and(|text| text.contains("mqtt://[REDACTED]@host"))
                );
                Ok(())
            })?;
        }
    }
    Ok(())
}

#[test]
fn opaque_details_cannot_select_typed_translations_and_are_sanitized() {
    let localizer = Localizer::new(Language::SimplifiedChinese);
    let credential = ["sample", "_credential"].concat();
    let opaque = ClientError::Codec(mqtt_client::ClientCodecError::Opaque(format!(
        "malformed remaining length; token={credential}"
    )));
    let rendered = error(&localizer, &opaque);
    assert!(rendered.contains("malformed remaining length"));
    assert!(rendered.contains("REDACTED"));
    assert!(!rendered.contains(&credential));
    let publish = publish_rejected(
        &localizer,
        ReasonCode::NotAuthorized,
        Some(&format!("password={credential}")),
    );
    assert!(publish.contains("0x87"));
    assert!(!publish.contains(&credential));
}

#[test]
fn fallback_and_protocol_values_redact_credentials_at_the_exception_boundary() {
    let credential = ["sample", "_credential"].concat();
    for language in [Language::English, Language::SimplifiedChinese] {
        let localizer = Localizer::new(language);
        let errors: Vec<crate::callback::AnyError> = vec![
            mqtt_transport::TransportError::InvalidUri(format!(
                "dependency context; token={credential}"
            ))
            .into(),
            ProtoError::UnsupportedProtocol {
                name: format!("protocol context; password={credential}"),
                level: 7,
            }
            .into(),
            ProtoError::ReasonNotAllowed {
                code: 128,
                kind: "packet context; secret=sample_credential",
            }
            .into(),
        ];
        for error in errors {
            assert!(format!("{error:?}").contains(&credential));
            let rendered = super::error(&localizer, error.as_ref());
            assert!(!rendered.contains(&credential), "{rendered}");
            assert!(rendered.contains("context"));
            assert!(rendered.contains("REDACTED"));
            assert!(format!("{error:?}").contains(&credential));
            let exception = to_runtime_err(&localizer, error);
            Python::attach(|py| {
                assert!(exception.is_instance_of::<pyo3::exceptions::PyRuntimeError>(py));
                assert!(!exception.value(py).to_string().contains(&credential));
            });
        }
    }
}

#[test]
fn exception_causes_redact_escaped_keys_headers_and_query_values() {
    let first = ["alpha", "_value"].concat();
    let last = ["omega", "_value"].concat();
    for language in [Language::English, Language::SimplifiedChinese] {
        let localizer = Localizer::new(language);
        let errors: Vec<crate::callback::AnyError> = vec![
            ClientError::Proto(ProtoError::WildcardInTopicName(format!(
                r#"{{"password":"{first} {last}"}}/+"#
            )))
            .into(),
            std::io::Error::other(format!(
                "Authorization: Digest username=alice, response={first},{last}\ncontext"
            ))
            .into(),
            std::io::Error::other(format!(
                "wss://host/mqtt?token={first},{last}&mode=safe context"
            ))
            .into(),
        ];
        for error in errors {
            let raw = error.to_string();
            assert!(raw.contains(&first));
            assert!(raw.contains(&last));
            let exception = to_runtime_err(&localizer, error);
            Python::attach(|py| {
                let mut error = Some(exception);
                while let Some(cause) = error {
                    let text = cause.value(py).to_string();
                    assert!(!text.contains(&first), "{text}");
                    assert!(!text.contains(&last), "{text}");
                    assert!(text.contains("REDACTED"), "{text}");
                    assert!(cause.is_instance_of::<pyo3::exceptions::PyRuntimeError>(py));
                    error = cause.cause(py);
                }
            });
        }
    }
}
