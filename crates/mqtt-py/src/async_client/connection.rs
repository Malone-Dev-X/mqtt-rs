//! Engine initialization as a native coroutine.

use super::{AsyncClient, AsyncState, capture};
use crate::callback::to_runtime_err;
use crate::command::PycCommand;
use crate::connection_options::DEFAULT_PY_CLIENT_ID;
use crate::driver_control::DriverControl;
use mqtt_client::ClientConfig;
use mqtt_py_core::lock_or_recover;
use pyo3::prelude::*;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

struct ConnectCleanup {
    state: Arc<Mutex<AsyncState>>,
    control: DriverControl,
    armed: bool,
}

impl ConnectCleanup {
    fn disarm(mut self) {
        self.armed = false;
    }

    fn cleanup(mut self) {
        self.clear();
        self.armed = false;
    }

    fn clear(&self) {
        self.control.request_shutdown();
        let mut state = lock_or_recover(&self.state);
        state.cmd_tx = None;
        state.driver = None;
        state.events_rx = None;
    }
}

impl Drop for ConnectCleanup {
    fn drop(&mut self) {
        if self.armed {
            self.clear();
        }
    }
}

#[pymethods]
impl AsyncClient {
    /// Await background engine initialization; `on_connect` confirms the network handshake.
    async fn connect(slf: Py<Self>, uri: String, client_id: Option<String>) -> PyResult<()> {
        let (state, options, localizer, on_connect, on_publish, on_disconnect, on_log, worker) =
            capture(&slf, |client| {
                (
                    Arc::clone(&client.state),
                    client.options.clone(),
                    client.localizer.clone(),
                    Arc::clone(&client.on_connect),
                    Arc::clone(&client.on_publish),
                    Arc::clone(&client.on_disconnect),
                    Arc::clone(&client.on_log),
                    Arc::clone(&client.worker),
                )
            })?;
        drop(slf);
        {
            let current = lock_or_recover(&state);
            if current.cmd_tx.as_ref().is_some_and(|tx| !tx.is_closed()) {
                return Err(pyo3::exceptions::PyRuntimeError::new_err(
                    localizer.text("py-already-connected"),
                ));
            }
        }
        let mut cfg = ClientConfig::new(
            uri,
            client_id.unwrap_or_else(|| DEFAULT_PY_CLIENT_ID.into()),
        );
        options.apply_to(&mut cfg);
        let (events, receiver) = crate::queue::async_channel();
        let context = crate::driver::Context {
            events: Some(events),
            on_message: None,
            on_connect,
            on_publish,
            on_disconnect,
            on_log,
            localizer: localizer.clone(),
            shared: None,
            worker,
        };
        let (sender, commands) = mpsc::channel::<PycCommand>(256);
        let (control, shutdown) = DriverControl::new();
        let initialized = crate::driver::start(cfg, commands, context, control.clone(), shutdown)
            .map_err(|error| to_runtime_err(&localizer, error.into()))?;
        {
            let mut current = lock_or_recover(&state);
            current.cmd_tx = Some(sender);
            current.driver = Some(control.clone());
            current.events_rx = Some(Arc::new(tokio::sync::Mutex::new(receiver)));
        }
        let cleanup = ConnectCleanup {
            state: Arc::clone(&state),
            control: control.clone(),
            armed: true,
        };
        let outcome = initialized.wait_async(options.connect_timeout).await;
        let result = crate::localization::initialization(&localizer, outcome);
        if result.is_ok() {
            cleanup.disarm();
            Ok(())
        } else {
            let _ = control.stop_async().await;
            cleanup.cleanup();
            result
        }
    }
}
