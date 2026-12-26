//! MQTT client with native asyncio awaitables and a background Tokio runtime.

use crate::command::PycCommand;
use crate::connection_options::ConnectionOptions;
use crate::driver_control::DriverControl;
use crate::events::PyEvent;
use crate::queue::AsyncReceiver;
use mqtt_i18n::Localizer;
use pyo3::prelude::*;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc as tokio_mpsc;

mod callbacks;
mod commands;
mod configuration;
mod connection;
mod control;

/// Connection-owned async state mutated without holding a Python borrow across awaits.
#[derive(Default)]
pub(crate) struct AsyncState {
    /// Background engine command bridge, populated on connection.
    pub(crate) cmd_tx: Option<tokio_mpsc::Sender<PycCommand>>,
    pub(crate) driver: Option<DriverControl>,
    /// Async event receiver, protected for Send + Sync Python access.
    pub(crate) events_rx: Option<Arc<tokio::sync::Mutex<AsyncReceiver<PyEvent>>>>,
}

/// Background MQTT engine exposing native awaitables for connection and I/O methods.
///
/// Configuration, callback, and property methods remain synchronous. Keyword-only
/// `language` defaults to `en`; `auto` snapshots standard locale environment
/// variables and the platform locale, excluding `MQTT_LANG`.
#[pyclass]
pub struct AsyncClient {
    pub(crate) localizer: Localizer,
    pub(crate) state: Arc<Mutex<AsyncState>>,
    pub(crate) options: ConnectionOptions,
    /// Callback slots cloned into the background driver.
    pub(crate) on_connect: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    pub(crate) on_publish: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    pub(crate) on_subscribe: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    pub(crate) on_disconnect: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    pub(crate) on_log: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    /// Serial callback worker shared by the driver and the command bridges.
    pub(crate) worker: Arc<crate::callback_worker::Worker>,
}

pub(super) fn capture<T>(
    client: &Py<AsyncClient>,
    f: impl FnOnce(&AsyncClient) -> T,
) -> PyResult<T> {
    Python::attach(|py| {
        let client = client.try_borrow(py)?;
        Ok(f(&client))
    })
}

#[pymethods]
impl AsyncClient {
    /// Construct without connecting; keyword-only settings are resolved before Will validation.
    #[new]
    #[expect(
        clippy::too_many_arguments,
        reason = "Preserve the public Python constructor's positional parameters"
    )]
    #[pyo3(signature = (session_expiry_interval = None, receive_maximum = None, max_packet_size = None, topic_alias_max = None, username = None, password = None, will = None, *, language = "en", clean_start = None, persistence_path = None))]
    fn new(
        session_expiry_interval: Option<u32>,
        receive_maximum: Option<u16>,
        max_packet_size: Option<u32>,
        topic_alias_max: Option<u16>,
        username: Option<String>,
        password: Option<String>,
        will: Option<(String, Vec<u8>, u8, bool)>,
        language: &str,
        clean_start: Option<bool>,
        persistence_path: Option<std::path::PathBuf>,
    ) -> PyResult<Self> {
        let localizer = crate::localization::select(language)?;
        let will = will
            .map(|(t, p, q, r)| crate::localization::will(&localizer, t, p, q, r))
            .transpose()?;
        Ok(Self {
            localizer,
            state: Arc::new(Mutex::new(AsyncState::default())),
            options: ConnectionOptions {
                session_expiry_interval,
                receive_maximum,
                max_packet_size,
                topic_alias_max,
                username,
                password,
                will,
                clean_start,
                persistence_path,
                ..ConnectionOptions::default()
            },
            on_connect: Arc::new(Mutex::new(None)),
            on_publish: Arc::new(Mutex::new(None)),
            on_subscribe: Arc::new(Mutex::new(None)),
            on_disconnect: Arc::new(Mutex::new(None)),
            on_log: Arc::new(Mutex::new(None)),
            worker: Arc::new(
                crate::callback_worker::Worker::start().map_err(|error| {
                    pyo3::exceptions::PyRuntimeError::new_err(error.to_string())
                })?,
            ),
        })
    }

    /// The immutable resolved language tag (`en` or `zh-CN`).
    #[getter]
    fn language(&self) -> &'static str {
        self.localizer.language().tag()
    }
}
