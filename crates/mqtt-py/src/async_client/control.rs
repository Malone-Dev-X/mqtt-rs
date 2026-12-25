//! Disconnect and transfer the async event stream to Python.

use super::{AsyncClient, capture};
use mqtt_py_core::lock_or_recover;
use pyo3::prelude::*;
use std::sync::Arc;

#[pymethods]
impl AsyncClient {
    /// Await shutdown (up to three seconds), close the event stream, and invoke disconnect callbacks.
    async fn disconnect(slf: Py<Self>) -> PyResult<()> {
        let (state, localizer, on_disconnect, on_log) = capture(&slf, |client| {
            (
                Arc::clone(&client.state),
                client.localizer.clone(),
                Arc::clone(&client.on_disconnect),
                Arc::clone(&client.on_log),
            )
        })?;
        drop(slf);
        let control = {
            let current = lock_or_recover(&state);
            current.driver.clone()
        };
        let stopped = match control {
            Some(control) => control.stop_async().await,
            None => true,
        };
        if !stopped {
            return Err(pyo3::exceptions::PyTimeoutError::new_err(
                localizer.text("py-shutdown-timeout"),
            ));
        }
        crate::callback::invoke_on_disconnect(&on_disconnect);
        crate::callback::invoke_on_log(&on_log, "INFO", &localizer.text("py-disconnected"));
        Ok(())
    }

    /// Take the event stream, consumed with `await next()` or `async for`.
    fn events(&self) -> PyResult<crate::events::Events> {
        let mut state = lock_or_recover(&self.state);
        if let Some(rx) = state.events_rx.take() {
            return Ok(crate::events::Events { rx });
        }
        // Distinguish a second call on a live client from never having connected.
        if state.cmd_tx.as_ref().is_some_and(|tx| !tx.is_closed()) {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                self.localizer.text("py-events-taken"),
            ));
        }
        Err(crate::callback::publish_err(&self.localizer))
    }
}
