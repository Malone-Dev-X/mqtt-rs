//! Callback slots and stop coordination shared with the background thread.
//! Poison-safe lock recovery lives in `mqtt-py-core`.

use pyo3::Py;
use pyo3::PyAny;
use std::sync::{Arc, Condvar, Mutex};

use crate::callback_worker::Worker;

/// Shared callback and loop state.
pub(crate) struct Shared {
    pub(crate) on_message: Arc<Mutex<Option<Py<PyAny>>>>,
    pub(crate) on_connect: Arc<Mutex<Option<Py<PyAny>>>>,
    /// Shared ownership lets the independent callback worker and client setters use the same slot.
    pub(crate) on_publish: Arc<Mutex<Option<Py<PyAny>>>>,
    pub(crate) on_subscribe: Arc<Mutex<Option<Py<PyAny>>>>,
    pub(crate) on_disconnect: Arc<Mutex<Option<Py<PyAny>>>>,
    pub(crate) on_log: Arc<Mutex<Option<Py<PyAny>>>>,
    /// Serial callback worker shared by the driver and the command bridges.
    pub(crate) worker: Arc<Worker>,
    /// Block and wake `loop_forever`.
    pub(crate) stop: Mutex<bool>,
    pub(crate) stop_cv: Condvar,
}
