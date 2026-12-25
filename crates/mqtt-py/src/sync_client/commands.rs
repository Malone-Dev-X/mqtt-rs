//! Blocking publication and subscription command bridges.

use super::Client;
use crate::callback::{AnyError, command_err, publish_err, to_runtime_err};
use crate::callback_worker::Callback;
use crate::command::{PySubscribeOptions, PycCommand, Reply};
use mqtt_client::PublishResult;
use pyo3::prelude::*;
use std::sync::mpsc;

#[pymethods]
impl Client {
    /// Release Python while waiting for MQTT 5 reauthentication with a ten-second exchange deadline.
    /// A missing or closed command channel raises `ConnectionError`; engine failures raise `RuntimeError`.
    fn reauthenticate(slf: Py<Self>, py: Python<'_>) -> PyResult<()> {
        let (tx, localizer) = {
            let client = slf.try_borrow(py)?;
            (client.cmd_tx.clone(), client.localizer.clone())
        };
        let tx = tx.ok_or_else(|| publish_err(&localizer))?;
        let (rt, rr) = mpsc::channel();
        tx.try_send(PycCommand::Reauthenticate {
            reply: Reply::Sync(rt),
        })
        .map_err(|error| command_err(&localizer, error))?;
        py.detach(move || rr.recv())
            .map_err(|_| publish_err(&localizer))?
            .map_err(|error| to_runtime_err(&localizer, error))
    }

    /// Accept a publication: 0 online or 1 queued offline; completion uses `on_publish`.
    #[pyo3(signature = (topic, payload, qos = 0, retain = false))]
    fn publish(
        &self,
        py: Python,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
    ) -> PyResult<u8> {
        Self::send_publish(self, py, topic, payload, qos, retain, Vec::new())
    }

    /// Publish with explicit MQTT 5 User Properties.
    #[pyo3(signature = (topic, payload, qos, retain, properties))]
    fn publish_properties(
        &self,
        py: Python,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
        properties: Vec<(String, String)>,
    ) -> PyResult<u8> {
        Self::send_publish(self, py, topic, payload, qos, retain, properties)
    }

    /// Subscribe to a filter with MQTT 5 options; wait for the matching successful SUBACK.
    fn subscribe(&self, py: Python, filter: String, options: PySubscribeOptions) -> PyResult<()> {
        let options = options.validate(&self.localizer)?;
        let tx = self
            .cmd_tx
            .as_ref()
            .ok_or_else(|| publish_err(&self.localizer))?;
        let (rt, rr) = mpsc::channel::<Result<(), AnyError>>();
        tx.try_send(PycCommand::Subscribe {
            filter: filter.clone(),
            options,
            reply: Some(Reply::Sync(rt)),
        })
        .map_err(|error| command_err(&self.localizer, error))?;
        let result = py
            .detach(move || rr.recv())
            .map_err(|_| publish_err(&self.localizer))
            .and_then(|r| r.map_err(|error| to_runtime_err(&self.localizer, error)));
        if result.is_ok() {
            let _ = self.shared.worker.send(Callback::Subscribe(
                self.shared.on_subscribe.clone(),
                filter,
                options.qos.bits(),
            ));
        }
        result
    }

    /// Subscribe to multiple filters; extraction and QoS errors raise before submission, and engine failures return False per filter.
    #[pyo3(signature = (filters))]
    fn subscribe_many(
        &self,
        py: Python,
        filters: Vec<(String, PySubscribeOptions)>,
    ) -> PyResult<Vec<bool>> {
        let filters = filters
            .into_iter()
            .map(|(filter, options)| {
                options
                    .validate(&self.localizer)
                    .map(|options| (filter, options))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let tx = self
            .cmd_tx
            .as_ref()
            .ok_or_else(|| publish_err(&self.localizer))?;
        let mut results = Vec::with_capacity(filters.len());
        for (filter, options) in filters {
            let (rt, rr) = mpsc::channel::<Result<(), AnyError>>();
            tx.try_send(PycCommand::Subscribe {
                filter: filter.clone(),
                options,
                reply: Some(Reply::Sync(rt)),
            })
            .map_err(|error| command_err(&self.localizer, error))?;
            let ok = py
                .detach(move || rr.recv())
                .map_err(|_| publish_err(&self.localizer))?
                .is_ok();
            if ok {
                let _ = self.shared.worker.send(Callback::Subscribe(
                    self.shared.on_subscribe.clone(),
                    filter,
                    options.qos.bits(),
                ));
            }
            results.push(ok);
        }
        Ok(results)
    }

    /// Wait up to ten seconds for the matching successful UNSUBACK; rejection or disconnect raises.
    fn unsubscribe(&self, py: Python, filter: String) -> PyResult<()> {
        let tx = self
            .cmd_tx
            .as_ref()
            .ok_or_else(|| publish_err(&self.localizer))?;
        let (rt, rr) = mpsc::channel::<Result<(), AnyError>>();
        tx.try_send(PycCommand::Unsubscribe {
            filter,
            reply: Some(Reply::Sync(rt)),
        })
        .map_err(|error| command_err(&self.localizer, error))?;
        py.detach(move || rr.recv())
            .map_err(|_| publish_err(&self.localizer))
            .and_then(|r| r.map_err(|error| to_runtime_err(&self.localizer, error)))
    }
}

impl Client {
    /// Shared command bridge for publish methods.
    pub(super) fn send_publish(
        &self,
        py: Python,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
        props: Vec<(String, String)>,
    ) -> PyResult<u8> {
        // Reject invalid QoS synchronously with the same ValueError used by
        // subscribe and Message, instead of a background RuntimeError.
        mqtt_proto::qos::QoS::parse_strict(qos).map_err(|source| {
            pyo3::exceptions::PyValueError::new_err(crate::localization::qos_message(
                &self.localizer,
                "py-invalid-qos",
                qos,
                &source,
            ))
        })?;
        let tx = self
            .cmd_tx
            .as_ref()
            .ok_or_else(|| publish_err(&self.localizer))?;
        let (rt, rr) = mpsc::channel::<Result<PublishResult, AnyError>>();
        tx.try_send(PycCommand::Publish {
            topic,
            payload,
            qos,
            retain,
            props,
            reply: Some(Reply::Sync(rt)),
        })
        .map_err(|error| command_err(&self.localizer, error))?;
        let out = py.detach(move || rr.recv());
        let status = out
            .map_err(|_| publish_err(&self.localizer))?
            .map_err(|error| to_runtime_err(&self.localizer, error))?;
        Ok(crate::command::publish_status(status))
    }
}
