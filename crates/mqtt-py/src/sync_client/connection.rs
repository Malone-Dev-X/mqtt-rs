//! Background engine startup without retaining a Python borrow across initialization.

use super::Client;
use crate::callback::to_runtime_err;
use crate::command::PycCommand;
use crate::connection_options::DEFAULT_PY_CLIENT_ID;
use mqtt_client::ClientConfig;
use mqtt_proto::DEFAULT_KEEP_ALIVE;
use mqtt_py_core::lock_or_recover;
use pyo3::prelude::*;
use tokio::sync::mpsc;

#[pymethods]
impl Client {
    /// Initialize the engine; `on_connect` confirms the network handshake.
    fn connect(slf: Py<Self>, py: Python) -> PyResult<()> {
        let mut client = slf.try_borrow_mut(py)?;
        if client.cmd_tx.as_ref().is_some_and(|tx| !tx.is_closed()) {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                client.localizer.text("py-already-connected"),
            ));
        }
        let mut cfg = ClientConfig::new(
            &client.uri,
            client
                .client_id
                .clone()
                .unwrap_or_else(|| DEFAULT_PY_CLIENT_ID.into()),
        );
        cfg.keep_alive = client.keep_alive.unwrap_or(DEFAULT_KEEP_ALIVE);
        client.options.apply_to(&mut cfg);
        let context = crate::driver::Context {
            events: None,
            on_message: Some(client.shared.on_message.clone()),
            on_connect: client.shared.on_connect.clone(),
            on_publish: client.shared.on_publish.clone(),
            on_disconnect: client.shared.on_disconnect.clone(),
            on_log: client.shared.on_log.clone(),
            localizer: client.localizer.clone(),
            shared: Some(client.shared.clone()),
            worker: client.shared.worker.clone(),
        };
        *lock_or_recover(&client.shared.stop) = false;
        let (sender, commands) = mpsc::channel::<PycCommand>(256);
        let (control, shutdown) = crate::driver_control::DriverControl::new();
        let initialized = crate::driver::start(cfg, commands, context, control.clone(), shutdown)
            .map_err(|error| to_runtime_err(&client.localizer, error.into()))?;
        client.cmd_tx = Some(sender);
        client.driver = Some(control.clone());
        let timeout = client.options.connect_timeout;
        let localizer = client.localizer.clone();
        drop(client);
        crate::driver::wait_for_initialization(py, initialized, timeout, &localizer, control)
    }
}
