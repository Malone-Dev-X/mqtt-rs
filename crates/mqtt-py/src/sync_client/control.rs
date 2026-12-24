//! Explicit shutdown and loop waiting share the background completion signal.

use super::Client;
use mqtt_py_core::lock_or_recover;
use pyo3::prelude::*;

#[pymethods]
impl Client {
    /// Wait for network and driver shutdown without waiting for arbitrary user callback code.
    fn disconnect(slf: Py<Self>, py: Python) -> PyResult<()> {
        let (control, localizer, shared) = {
            let client = slf.try_borrow(py)?;
            (
                client.driver.clone(),
                client.localizer.clone(),
                client.shared.clone(),
            )
        };
        if !py.detach(move || control.is_none_or(|driver| driver.stop())) {
            return Err(pyo3::exceptions::PyTimeoutError::new_err(
                localizer.text("py-shutdown-timeout"),
            ));
        }
        // Wake loop_forever even when connect was never called (control is None).
        *lock_or_recover(&shared.stop) = true;
        shared.stop_cv.notify_all();
        crate::callback::invoke_on_disconnect(&shared.on_disconnect);
        crate::callback::invoke_on_log(&shared.on_log, "INFO", &localizer.text("py-disconnected"));
        Ok(())
    }

    /// Release the Python borrow while waiting so another thread can disconnect or configure callbacks.
    fn loop_forever(slf: Py<Self>, py: Python) -> PyResult<()> {
        let shared = slf.try_borrow(py)?.shared.clone();
        py.detach(move || {
            let mut stop = lock_or_recover(&shared.stop);
            while !*stop {
                match shared.stop_cv.wait(stop) {
                    Ok(guard) => stop = guard,
                    Err(_) => break,
                }
            }
        });
        Ok(())
    }

    /// Compatibility no-op; `connect()` already starts the background event pump.
    fn loop_start(&self) {}

    /// Enter the client context manager and return the client.
    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Disconnect and leave the client context manager.
    fn __exit__(
        slf: Py<Self>,
        py: Python,
        _exc_type: Option<Bound<'_, PyAny>>,
        _exc_val: Option<Bound<'_, PyAny>>,
        _exc_tb: Option<Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        Self::disconnect(slf, py)
    }
}
