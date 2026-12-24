//! Python callback slot accessors.

use super::Client;
use mqtt_py_core::lock_or_recover;
use pyo3::prelude::*;

#[pymethods]
impl Client {
    /// Return the connection callback.
    fn on_connect(&self, py: Python) -> Option<pyo3::Py<pyo3::PyAny>> {
        lock_or_recover(&self.shared.on_connect)
            .as_ref()
            .map(|c| c.clone_ref(py))
    }

    /// Set the connection callback (no arguments).
    fn set_on_connect(&mut self, _py: Python, cb: Option<Bound<'_, PyAny>>) -> PyResult<()> {
        *lock_or_recover(&self.shared.on_connect) = cb.map(|c| c.clone().unbind());
        Ok(())
    }

    /// Return the publish callback.
    fn on_publish(&self, py: Python) -> Option<pyo3::Py<pyo3::PyAny>> {
        lock_or_recover(&self.shared.on_publish)
            .as_ref()
            .map(|c| c.clone_ref(py))
    }

    /// Set the background completion callback: QoS 0 write, QoS 1 PUBACK, QoS 2 PUBCOMP.
    fn set_on_publish(&mut self, _py: Python, cb: Option<Bound<'_, PyAny>>) -> PyResult<()> {
        *lock_or_recover(&self.shared.on_publish) = cb.map(|c| c.clone().unbind());
        Ok(())
    }

    /// Return the subscription callback.
    fn on_subscribe(&self, py: Python) -> Option<pyo3::Py<pyo3::PyAny>> {
        lock_or_recover(&self.shared.on_subscribe)
            .as_ref()
            .map(|c| c.clone_ref(py))
    }

    /// Set the callback for successful SUBACK (filter and QoS arguments).
    fn set_on_subscribe(&mut self, _py: Python, cb: Option<Bound<'_, PyAny>>) -> PyResult<()> {
        *lock_or_recover(&self.shared.on_subscribe) = cb.map(|c| c.clone().unbind());
        Ok(())
    }

    /// Return the disconnection callback.
    fn on_disconnect(&self, py: Python) -> Option<pyo3::Py<pyo3::PyAny>> {
        lock_or_recover(&self.shared.on_disconnect)
            .as_ref()
            .map(|c| c.clone_ref(py))
    }

    /// Set the disconnection callback (no arguments).
    fn set_on_disconnect(&mut self, _py: Python, cb: Option<Bound<'_, PyAny>>) -> PyResult<()> {
        *lock_or_recover(&self.shared.on_disconnect) = cb.map(|c| c.clone().unbind());
        Ok(())
    }

    /// Return the log callback.
    fn on_log(&self, py: Python) -> Option<pyo3::Py<pyo3::PyAny>> {
        lock_or_recover(&self.shared.on_log)
            .as_ref()
            .map(|c| c.clone_ref(py))
    }

    /// Set the log callback (level and localized text arguments).
    fn set_on_log(&mut self, _py: Python, cb: Option<Bound<'_, PyAny>>) -> PyResult<()> {
        *lock_or_recover(&self.shared.on_log) = cb.map(|c| c.clone().unbind());
        Ok(())
    }

    /// Return the message callback.
    fn on_message(&self, py: Python) -> Option<pyo3::Py<pyo3::PyAny>> {
        lock_or_recover(&self.shared.on_message)
            .as_ref()
            .map(|c| c.clone_ref(py))
    }

    /// Set the message callback (one Message argument).
    fn set_on_message(&mut self, _py: Python, cb: Option<Bound<'_, PyAny>>) -> PyResult<()> {
        *lock_or_recover(&self.shared.on_message) = cb.map(|c| c.clone().unbind());
        Ok(())
    }
}
