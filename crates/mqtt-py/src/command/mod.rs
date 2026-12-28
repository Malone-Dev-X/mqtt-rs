//! Python-to-engine commands and subscription option extraction.
//! `mqtt_proto::SubscribeOptions` remains the authoritative option structure.

use mqtt_client::PublishResult;
use mqtt_proto::QoS;
use mqtt_proto::packet::SubscribeOptions as ProtoSubscribeOptions;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::sync::mpsc;

use crate::callback::AnyError;
use mqtt_i18n::Localizer;

pub(crate) fn publish_status(result: PublishResult) -> u8 {
    match result {
        PublishResult::Sent => 0,
        PublishResult::QueuedOffline => 1,
        _ => 1,
    }
}

/// Extract options without semantic validation before the client is available.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PySubscribeOptions {
    options: ProtoSubscribeOptions,
    qos_raw: u8,
}

impl PySubscribeOptions {
    /// Semantic QoS validation needs the originating client's language.
    pub(crate) fn validate(self, localizer: &Localizer) -> PyResult<ProtoSubscribeOptions> {
        let qos = QoS::parse_strict(self.qos_raw).map_err(|error| {
            pyo3::exceptions::PyValueError::new_err(crate::localization::qos_message(
                localizer,
                "py-invalid-qos",
                self.qos_raw,
                &error,
            ))
        })?;
        Ok(ProtoSubscribeOptions {
            qos,
            ..self.options
        })
    }
}

impl<'a, 'py> FromPyObject<'a, 'py> for PySubscribeOptions {
    type Error = PyErr;

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
        let ob = obj;
        // Accept dictionaries such as {"qos": 1, "no_local": true}; fall back below to attribute objects.
        if let Ok(dict) = ob.extract::<Bound<'py, PyDict>>() {
            let qos_raw: u8 = match dict.get_item("qos")? {
                Some(v) => v.extract()?,
                None => 0,
            };
            let no_local: bool = match dict.get_item("no_local")? {
                Some(v) => v.extract()?,
                None => false,
            };
            let retain_as_published: bool = match dict.get_item("retain_as_published")? {
                Some(v) => v.extract()?,
                None => false,
            };
            let retain_handling: u8 = match dict.get_item("retain_handling")? {
                Some(v) => v.extract()?,
                None => 0,
            };
            let subscription_id: Option<u32> = match dict.get_item("subscription_id")? {
                Some(v) => v.extract()?,
                None => None,
            };
            Ok(Self {
                qos_raw,
                options: ProtoSubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local,
                    retain_as_published,
                    retain_handling,
                    subscription_id,
                },
            })
        } else {
            // Keep the structural attribute form compatible with the `_OptionAttributes` protocol.
            let qos_raw: u8 = ob.getattr("qos")?.extract()?;
            Ok(Self {
                qos_raw,
                options: ProtoSubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: ob.getattr("no_local")?.extract()?,
                    retain_as_published: ob.getattr("retain_as_published")?.extract()?,
                    retain_handling: ob.getattr("retain_handling")?.extract()?,
                    subscription_id: ob.getattr("subscription_id")?.extract()?,
                },
            })
        }
    }
}

/// Completion reply for a command; the blocking and coroutine bridges use separate channels.
pub(crate) enum Reply<T> {
    Sync(mpsc::Sender<Result<T, AnyError>>),
    Async(tokio::sync::oneshot::Sender<Result<T, AnyError>>),
}

impl<T> Reply<T> {
    pub(crate) fn send(self, result: Result<T, AnyError>) {
        match self {
            Self::Sync(sender) => {
                let _ = sender.send(result);
            }
            Self::Async(sender) => {
                let _ = sender.send(result);
            }
        }
    }
}

/// Typed commands sent from Python to the background engine.
pub(crate) enum PycCommand {
    Reauthenticate {
        reply: Reply<()>,
    },
    Subscribe {
        filter: String,
        options: ProtoSubscribeOptions,
        reply: Option<Reply<()>>,
    },
    Unsubscribe {
        filter: String,
        reply: Option<Reply<()>>,
    },
    Publish {
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
        props: Vec<(String, String)>,
        reply: Option<Reply<PublishResult>>,
    },
}

mod helpers;
pub(crate) use helpers::{
    notify_subscribed, publish_command, reauthenticate_command, subscribe_command,
    unsubscribe_command, validate_publish_qos, validate_subscribe_filters,
};
