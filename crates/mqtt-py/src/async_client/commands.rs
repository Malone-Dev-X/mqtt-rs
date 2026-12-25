//! Native coroutine publication and subscription command bridges.

use super::{AsyncClient, AsyncState, capture};
use crate::callback::{command_err, publish_err, to_runtime_err};
use crate::callback_worker::Callback;
use crate::command::{PySubscribeOptions, PycCommand, Reply, publish_status};
use mqtt_i18n::Localizer;
use mqtt_py_core::lock_or_recover;
use pyo3::prelude::*;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc as tokio_mpsc;

fn command_tx(
    state: &Arc<Mutex<AsyncState>>,
    localizer: &Localizer,
) -> PyResult<tokio_mpsc::Sender<PycCommand>> {
    let sender = lock_or_recover(state).cmd_tx.clone();
    sender.ok_or_else(|| publish_err(localizer))
}

async fn send_publish(
    state: Arc<Mutex<AsyncState>>,
    localizer: Localizer,
    topic: String,
    payload: Vec<u8>,
    qos: u8,
    retain: bool,
    props: Vec<(String, String)>,
) -> PyResult<u8> {
    // Reject invalid QoS before sending a command, using the same ValueError as the sync facade.
    mqtt_proto::qos::QoS::parse_strict(qos).map_err(|source| {
        pyo3::exceptions::PyValueError::new_err(crate::localization::qos_message(
            &localizer,
            "py-invalid-qos",
            qos,
            &source,
        ))
    })?;
    let tx = command_tx(&state, &localizer)?;
    let (rt, rr) = tokio::sync::oneshot::channel();
    tx.try_send(PycCommand::Publish {
        topic,
        payload,
        qos,
        retain,
        props,
        reply: Some(Reply::Async(rt)),
    })
    .map_err(|error| command_err(&localizer, error))?;
    let result = rr.await.map_err(|_| publish_err(&localizer))?;
    let status = result.map_err(|error| to_runtime_err(&localizer, error))?;
    Ok(publish_status(status))
}

async fn send_command(
    client: Py<AsyncClient>,
    command: impl FnOnce(Reply<()>) -> PycCommand,
) -> PyResult<()> {
    let (state, localizer) = capture(&client, |c| (Arc::clone(&c.state), c.localizer.clone()))?;
    drop(client);
    let tx = command_tx(&state, &localizer)?;
    let (rt, rr) = tokio::sync::oneshot::channel();
    tx.try_send(command(Reply::Async(rt)))
        .map_err(|error| command_err(&localizer, error))?;
    let result = rr.await.map_err(|_| publish_err(&localizer))?;
    result.map_err(|error| to_runtime_err(&localizer, error))
}

#[pymethods]
impl AsyncClient {
    /// Await MQTT 5 reauthentication with a ten-second exchange deadline. Cancellation only stops waiting.
    /// A missing or closed command channel raises `ConnectionError`; engine failures raise `RuntimeError`.
    async fn reauthenticate(slf: Py<Self>) -> PyResult<()> {
        send_command(slf, |reply| PycCommand::Reauthenticate { reply }).await
    }

    /// Await command acceptance: 0 online or 1 queued offline; completion uses `on_publish`.
    #[pyo3(signature = (topic, payload, qos = 0, retain = false))]
    async fn publish(
        slf: Py<Self>,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
    ) -> PyResult<u8> {
        let (state, localizer) = capture(&slf, |client| {
            (Arc::clone(&client.state), client.localizer.clone())
        })?;
        drop(slf);
        send_publish(state, localizer, topic, payload, qos, retain, Vec::new()).await
    }

    /// Await publication with explicit MQTT 5 User Properties.
    #[pyo3(signature = (topic, payload, qos, retain, properties))]
    async fn publish_properties(
        slf: Py<Self>,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
        properties: Vec<(String, String)>,
    ) -> PyResult<u8> {
        let (state, localizer) = capture(&slf, |client| {
            (Arc::clone(&client.state), client.localizer.clone())
        })?;
        drop(slf);
        send_publish(state, localizer, topic, payload, qos, retain, properties).await
    }

    /// Await subscription and the matching successful SUBACK.
    async fn subscribe(slf: Py<Self>, filter: String, options: PySubscribeOptions) -> PyResult<()> {
        let (state, localizer, on_subscribe, worker) = capture(&slf, |client| {
            (
                Arc::clone(&client.state),
                client.localizer.clone(),
                Arc::clone(&client.on_subscribe),
                Arc::clone(&client.worker),
            )
        })?;
        drop(slf);
        let options = options.validate(&localizer)?;
        let tx = command_tx(&state, &localizer)?;
        let (rt, rr) = tokio::sync::oneshot::channel();
        tx.try_send(PycCommand::Subscribe {
            filter: filter.clone(),
            options,
            reply: Some(Reply::Async(rt)),
        })
        .map_err(|error| command_err(&localizer, error))?;
        let result = rr
            .await
            .map_err(|_| publish_err(&localizer))
            .and_then(|result| result.map_err(|error| to_runtime_err(&localizer, error)));
        if result.is_ok() {
            let _ = worker.send(Callback::Subscribe(
                on_subscribe,
                filter,
                options.qos.bits(),
            ));
        }
        result
    }

    /// Await a batch of subscriptions; extraction and QoS errors raise before submission, and engine failures return False per filter.
    #[pyo3(signature = (filters))]
    async fn subscribe_many(
        slf: Py<Self>,
        filters: Vec<(String, PySubscribeOptions)>,
    ) -> PyResult<Vec<bool>> {
        let (state, localizer, on_subscribe, worker) = capture(&slf, |client| {
            (
                Arc::clone(&client.state),
                client.localizer.clone(),
                Arc::clone(&client.on_subscribe),
                Arc::clone(&client.worker),
            )
        })?;
        drop(slf);
        let filters = filters
            .into_iter()
            .map(|(filter, options)| {
                options
                    .validate(&localizer)
                    .map(|options| (filter, options))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let tx = command_tx(&state, &localizer)?;
        let mut results = Vec::with_capacity(filters.len());
        for (filter, options) in filters {
            let (rt, rr) = tokio::sync::oneshot::channel();
            tx.try_send(PycCommand::Subscribe {
                filter: filter.clone(),
                options,
                reply: Some(Reply::Async(rt)),
            })
            .map_err(|error| command_err(&localizer, error))?;
            let ok = rr.await.map_err(|_| publish_err(&localizer))?.is_ok();
            if ok {
                let _ = worker.send(Callback::Subscribe(
                    on_subscribe.clone(),
                    filter,
                    options.qos.bits(),
                ));
            }
            results.push(ok);
        }
        Ok(results)
    }

    /// Await successful UNSUBACK; rejection, disconnect, or a ten-second wait timeout raises.
    async fn unsubscribe(slf: Py<Self>, filter: String) -> PyResult<()> {
        send_command(slf, |reply| PycCommand::Unsubscribe {
            filter,
            reply: Some(reply),
        })
        .await
    }
}
