//! Engine initialization and bounded event receiver ownership.

use super::AsyncClient;
use crate::callback::to_runtime_err;
use crate::command::PycCommand;
use crate::connection_options::DEFAULT_PY_CLIENT_ID;
use mqtt_client::ClientConfig;
use pyo3::prelude::*;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

#[pymethods]
impl AsyncClient {
    /// Initialize the engine; the callback confirms a successful network handshake.
    fn connect(slf: Py<Self>, py: Python, uri: String, client_id: Option<String>) -> PyResult<()> {
        let mut client = slf.try_borrow_mut(py)?;
        if client.cmd_tx.as_ref().is_some_and(|tx| !tx.is_closed()) {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                client.localizer.text("py-already-connected"),
            ));
        }
        let mut cfg = ClientConfig::new(
            uri,
            client_id.unwrap_or_else(|| DEFAULT_PY_CLIENT_ID.into()),
        );
        client.options.apply_to(&mut cfg);
        let (events, receiver) = crate::queue::channel();
        let context = crate::driver::Context {
            events: Some(events),
            on_message: None,
            on_connect: client.on_connect.clone(),
            on_publish: client.on_publish.clone(),
            on_disconnect: client.on_disconnect.clone(),
            on_log: client.on_log.clone(),
            localizer: client.localizer.clone(),
            shared: None,
            worker: client.worker.clone(),
        };
        let (sender, commands) = mpsc::channel::<PycCommand>(256);
        let (control, shutdown) = crate::driver_control::DriverControl::new();
        let initialized = crate::driver::start(cfg, commands, context, control.clone(), shutdown)
            .map_err(|error| to_runtime_err(&client.localizer, error.into()))?;
        client.cmd_tx = Some(sender);
        client.driver = Some(control.clone());
        client.events_rx = Some(Arc::new(Mutex::new(receiver)));
        let timeout = client.options.connect_timeout;
        let localizer = client.localizer.clone();
        drop(client);
        crate::driver::wait_for_initialization(py, initialized, timeout, &localizer, control)
    }
}
