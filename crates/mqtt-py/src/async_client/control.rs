//! Disconnect and transfer the blocking event stream to Python.

use super::AsyncClient;
use pyo3::prelude::*;

#[pymethods]
impl AsyncClient {
    /// Disconnect and release the event stream.
    fn disconnect(slf: Py<Self>, py: Python) -> PyResult<()> {
        let (control, localizer, on_disconnect, on_log) = {
            let client = slf.try_borrow(py)?;
            (
                client.driver.clone(),
                client.localizer.clone(),
                client.on_disconnect.clone(),
                client.on_log.clone(),
            )
        };
        if !py.detach(move || control.is_none_or(|driver| driver.stop())) {
            return Err(pyo3::exceptions::PyTimeoutError::new_err(
                localizer.text("py-shutdown-timeout"),
            ));
        }
        crate::callback::invoke_on_disconnect(&on_disconnect);
        crate::callback::invoke_on_log(&on_log, "INFO", &localizer.text("py-disconnected"));
        Ok(())
    }

    /// Take the event stream, consumed with its blocking `next()` method.
    fn events(&mut self) -> PyResult<crate::events::Events> {
        if let Some(rx) = self.events_rx.take() {
            return Ok(crate::events::Events { rx });
        }
        // Distinguish a second call on a live client from never having connected.
        if self.cmd_tx.as_ref().is_some_and(|tx| !tx.is_closed()) {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                self.localizer.text("py-events-taken"),
            ));
        }
        Err(crate::callback::publish_err(&self.localizer))
    }
}
