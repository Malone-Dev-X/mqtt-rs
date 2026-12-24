//! Immutable Python language selection and semantic validation adapters.

use mqtt_i18n::{Localizer, Value, resolve, system_inputs};
use mqtt_proto::{ProtoError, packet::LastWill, qos::QoS, topic::TopicName};
use pyo3::{exceptions::PyValueError, prelude::*};

/// Python opts into environment discovery only with `language="auto"`.
pub(crate) fn select(language: &str) -> PyResult<Localizer> {
    let mut inputs = if language.trim().eq_ignore_ascii_case("auto") {
        system_inputs()
    } else {
        Default::default()
    };
    inputs.application = None;
    inputs.explicit = Some(language.to_owned());
    resolve(&inputs).map(Localizer::new).map_err(|_| {
        let english = Localizer::new(mqtt_i18n::Language::English);
        PyValueError::new_err(english.format(
            "py-unsupported-language",
            &[("language", Value::Text(language))],
        ))
    })
}

/// Preserve the existing initialization exception categories for both bridges.
pub(crate) fn initialization(
    localizer: &Localizer,
    result: Result<Result<(), crate::callback::AnyError>, std::sync::mpsc::RecvTimeoutError>,
) -> PyResult<()> {
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(crate::callback::to_connection_err(localizer, error)),
        Err(_) => Err(pyo3::exceptions::PyRuntimeError::new_err(
            localizer.text("py-connect-timeout"),
        )),
    }
}

pub(crate) fn protocol(
    localizer: &Localizer,
    version: &str,
) -> PyResult<mqtt_proto::ProtocolVersion> {
    mqtt_py_core::parse_protocol_version(version).map_err(|_| {
        PyValueError::new_err(localizer.format(
            "py-unsupported-protocol",
            &[("version", Value::Text(version))],
        ))
    })
}

pub(crate) fn will(
    localizer: &Localizer,
    topic: String,
    payload: Vec<u8>,
    qos: u8,
    retain: bool,
) -> PyResult<LastWill> {
    let topic = TopicName::new(&topic).map_err(|error| {
        PyValueError::new_err(localizer.format(
            "py-invalid-will-topic",
            &[(
                "detail",
                Value::Text(&super::diagnostics::proto(localizer, &error)),
            )],
        ))
    })?;
    let quality = QoS::parse_strict(qos).map_err(|error| {
        PyValueError::new_err(qos_message(localizer, "py-invalid-will-qos", qos, &error))
    })?;
    let mut will = LastWill::new(topic, bytes::Bytes::from(payload), quality);
    will.retain = retain;
    Ok(will)
}

pub(crate) fn qos_message(
    localizer: &Localizer,
    id: &str,
    value: u8,
    error: &ProtoError,
) -> String {
    localizer.format(
        id,
        &[
            ("qos", Value::Number(i64::from(value))),
            (
                "detail",
                Value::Text(&super::diagnostics::proto(localizer, error)),
            ),
        ],
    )
}
