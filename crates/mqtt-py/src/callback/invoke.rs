//! Callback slot locks are released before arbitrary Python code runs.

use pyo3::prelude::*;

use crate::message::Message;
use mqtt_py_core::lock_or_recover;

/// Clone a callback reference while holding the slot lock, then release the
/// lock before any user Python code runs.
fn clone_callback(
    slot: &std::sync::Mutex<Option<pyo3::Py<pyo3::PyAny>>>,
) -> Option<pyo3::Py<pyo3::PyAny>> {
    Python::attach(|py| lock_or_recover(slot).as_ref().map(|cb| cb.clone_ref(py)))
}

/// Invoke the message callback while containing arbitrary Python exceptions.
pub(crate) fn invoke_on_message(
    slot: &std::sync::Mutex<Option<pyo3::Py<pyo3::PyAny>>>,
    msg: &Message,
    _kind: &str,
) {
    let Some(cb) = clone_callback(slot) else {
        return;
    };
    let _ = Python::attach(|py| -> PyResult<()> {
        let m = Py::new(py, msg.clone())?;
        let m_any: Py<PyAny> = m.into();
        let cb_bound = cb.bind(py);
        if let Err(error) = cb_bound.call1((m_any,)) {
            // Surface user exceptions instead of silently discarding them.
            error.write_unraisable(py, Some(cb_bound));
        }
        Ok(())
    });
}

/// Invoke `on_connect` without arguments.
pub(crate) fn invoke_on_connect(slot: &std::sync::Mutex<Option<pyo3::Py<pyo3::PyAny>>>) {
    let Some(cb) = clone_callback(slot) else {
        return;
    };
    let _ = Python::attach(|py| -> PyResult<()> {
        let cb_bound = cb.bind(py);
        if let Err(error) = cb_bound.call0() {
            error.write_unraisable(py, Some(cb_bound));
        }
        Ok(())
    });
}

/// Invoke `on_publish` with a Message.
pub(crate) fn invoke_on_publish(
    slot: &std::sync::Mutex<Option<pyo3::Py<pyo3::PyAny>>>,
    msg: &Message,
) {
    let Some(cb) = clone_callback(slot) else {
        return;
    };
    let _ = Python::attach(|py| -> PyResult<()> {
        let m = Py::new(py, msg.clone())?;
        let m_any: Py<PyAny> = m.into();
        let cb_bound = cb.bind(py);
        if let Err(error) = cb_bound.call1((m_any,)) {
            error.write_unraisable(py, Some(cb_bound));
        }
        Ok(())
    });
}

/// Invoke `on_subscribe` with the filter and QoS.
pub(crate) fn invoke_on_subscribe(
    slot: &std::sync::Mutex<Option<pyo3::Py<pyo3::PyAny>>>,
    filter: &str,
    qos: u8,
) {
    let Some(cb) = clone_callback(slot) else {
        return;
    };
    let _ = Python::attach(|py| -> PyResult<()> {
        let cb_bound = cb.bind(py);
        if let Err(error) = cb_bound.call1((filter, qos)) {
            error.write_unraisable(py, Some(cb_bound));
        }
        Ok(())
    });
}

/// Invoke `on_disconnect` without arguments.
pub(crate) fn invoke_on_disconnect(slot: &std::sync::Mutex<Option<pyo3::Py<pyo3::PyAny>>>) {
    let Some(cb) = clone_callback(slot) else {
        return;
    };
    let _ = Python::attach(|py| -> PyResult<()> {
        let cb_bound = cb.bind(py);
        if let Err(error) = cb_bound.call0() {
            error.write_unraisable(py, Some(cb_bound));
        }
        Ok(())
    });
}

/// Invoke `on_log` with the level and localized message.
pub(crate) fn invoke_on_log(
    slot: &std::sync::Mutex<Option<pyo3::Py<pyo3::PyAny>>>,
    level: &str,
    msg: &str,
) {
    let Some(cb) = clone_callback(slot) else {
        return;
    };
    let _ = Python::attach(|py| -> PyResult<()> {
        let cb_bound = cb.bind(py);
        if let Err(error) = cb_bound.call1((level, msg)) {
            error.write_unraisable(py, Some(cb_bound));
        }
        Ok(())
    });
}
