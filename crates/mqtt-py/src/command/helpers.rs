//! Shared command preparation, validation, and subscription callback helpers.

use mqtt_client::PublishResult;
use mqtt_i18n::Localizer;
use mqtt_proto::QoS;
use mqtt_proto::packet::SubscribeOptions as ProtoSubscribeOptions;
use pyo3::prelude::*;

use super::{PySubscribeOptions, PycCommand, Reply};
use crate::callback_worker::{Callback, Slot, Worker};

/// Validate a Python publication QoS value with the client's localized error message.
pub(crate) fn validate_publish_qos(localizer: &Localizer, qos: u8) -> PyResult<()> {
    QoS::parse_strict(qos).map_err(|source| {
        pyo3::exceptions::PyValueError::new_err(crate::localization::qos_message(
            localizer,
            "py-invalid-qos",
            qos,
            &source,
        ))
    })?;
    Ok(())
}

/// Validate QoS values for a subscription batch before any command is submitted.
pub(crate) fn validate_subscribe_filters(
    filters: Vec<(String, PySubscribeOptions)>,
    localizer: &Localizer,
) -> PyResult<Vec<(String, ProtoSubscribeOptions)>> {
    filters
        .into_iter()
        .map(|(filter, options)| options.validate(localizer).map(|options| (filter, options)))
        .collect()
}

pub(crate) fn reauthenticate_command(reply: Reply<()>) -> PycCommand {
    PycCommand::Reauthenticate { reply }
}

pub(crate) fn subscribe_command(
    filter: String,
    options: ProtoSubscribeOptions,
    reply: Reply<()>,
) -> PycCommand {
    PycCommand::Subscribe {
        filter,
        options,
        reply: Some(reply),
    }
}

pub(crate) fn unsubscribe_command(filter: String, reply: Reply<()>) -> PycCommand {
    PycCommand::Unsubscribe {
        filter,
        reply: Some(reply),
    }
}

pub(crate) fn publish_command(
    topic: String,
    payload: Vec<u8>,
    qos: u8,
    retain: bool,
    props: Vec<(String, String)>,
    reply: Reply<PublishResult>,
) -> PycCommand {
    PycCommand::Publish {
        topic,
        payload,
        qos,
        retain,
        props,
        reply: Some(reply),
    }
}

/// Dispatch the subscription-success callback through the serial callback worker.
pub(crate) fn notify_subscribed(worker: &Worker, on_subscribe: Slot, filter: String, qos: u8) {
    let _ = worker.send(Callback::Subscribe(on_subscribe, filter, qos));
}
