//! Python message data and conversion from `mqtt_proto::Message`.
//! User Property extraction lives in `mqtt-py-core`.

use mqtt_proto::Message as EngineMessage;
use pyo3::prelude::*;

/// MQTT message carrying topic, payload bytes, QoS, retained flag, and User Properties.
#[pyclass]
#[derive(Clone, Default)]
pub struct Message {
    /// Validated MQTT topic name; application data is never translated.
    #[pyo3(get)]
    pub topic: String,
    /// Original payload bytes, preserved without localization.
    #[pyo3(get)]
    pub(crate) payload: Vec<u8>,
    /// Quality of Service: 0 at most once, 1 at least once, 2 exactly once.
    #[pyo3(get)]
    pub qos: u8,
    /// Whether the publication was retained; an empty retained payload deletes it.
    #[pyo3(get)]
    pub retain: bool,
    /// MQTT 5 User Property `(key, value)` pairs, preserved as application values.
    #[pyo3(get)]
    pub properties: Vec<(String, String)>,
}

impl From<&EngineMessage> for Message {
    fn from(m: &EngineMessage) -> Self {
        Self {
            topic: m.topic.as_str().to_string(),
            payload: m.payload.to_vec(),
            qos: m.qos.bits(),
            retain: m.retain,
            properties: mqtt_py_core::user_props(&m.properties),
        }
    }
}

#[pymethods]
impl Message {
    /// Construct a message with QoS 0, 1, or 2; invalid QoS values raise `ValueError`.
    #[new]
    #[pyo3(signature = (topic, payload, qos = 0, retain = false, properties = None))]
    fn new(
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
        properties: Option<Vec<(String, String)>>,
    ) -> PyResult<Self> {
        mqtt_proto::QoS::parse_strict(qos).map_err(|error| {
            let english = mqtt_i18n::Localizer::new(mqtt_i18n::Language::English);
            pyo3::exceptions::PyValueError::new_err(crate::localization::qos_message(
                &english,
                "py-invalid-qos",
                qos,
                &error,
            ))
        })?;
        Ok(Self {
            topic,
            payload,
            qos,
            retain,
            properties: properties.unwrap_or_default(),
        })
    }

    /// Return a diagnostic representation; message values are not localized.
    fn __repr__(&self) -> String {
        format!(
            "Message(topic={:?}, qos={}, retain={}, len={})",
            self.topic,
            self.qos,
            self.retain,
            self.payload.len()
        )
    }

    /// Return the unchanged payload as bytes.
    fn bytes(&self) -> Vec<u8> {
        self.payload.clone()
    }
}
