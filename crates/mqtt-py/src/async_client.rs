//! MQTT client with blocking Python bridges and a background Tokio runtime.

use crate::command::PycCommand;
use crate::connection_options::ConnectionOptions;
use crate::events::PyEvent;
use mqtt_i18n::Localizer;
use pyo3::prelude::*;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc as tokio_mpsc;

mod callbacks;
mod commands;
mod configuration;
mod connection;
mod control;

/// Background MQTT client with blocking command bridges and an event stream for asyncio hosts.
///
/// Blocking methods can be wrapped with `asyncio.to_thread`. Keyword-only
/// `language` defaults to `en`; `auto` snapshots standard locale environment
/// variables and the platform locale, excluding `MQTT_LANG`.
#[pyclass]
pub struct AsyncClient {
    localizer: Localizer,
    /// Background engine command bridge, populated on connection.
    cmd_tx: Option<tokio_mpsc::Sender<PycCommand>>,
    driver: Option<crate::driver_control::DriverControl>,
    /// Blocking event receiver, protected for Send + Sync Python access.
    events_rx: Option<Arc<Mutex<crate::queue::Receiver<PyEvent>>>>,
    options: ConnectionOptions,
    /// Callback slots cloned into the background driver.
    on_connect: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    on_publish: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    on_subscribe: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    on_disconnect: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    on_log: Arc<Mutex<Option<pyo3::Py<pyo3::PyAny>>>>,
    /// Serial callback worker shared by the driver and the command bridges.
    worker: Arc<crate::callback_worker::Worker>,
}

#[pymethods]
impl AsyncClient {
    /// Construct without connecting; `language` is keyword-only and resolved before Will validation.
    #[new]
    #[expect(
        clippy::too_many_arguments,
        reason = "Preserve the public Python constructor's positional parameters"
    )]
    #[pyo3(signature = (session_expiry_interval = None, receive_maximum = None, max_packet_size = None, topic_alias_max = None, username = None, password = None, will = None, *, language = "en"))]
    fn new(
        session_expiry_interval: Option<u32>,
        receive_maximum: Option<u16>,
        max_packet_size: Option<u32>,
        topic_alias_max: Option<u16>,
        username: Option<String>,
        password: Option<String>,
        will: Option<(String, Vec<u8>, u8, bool)>,
        language: &str,
    ) -> PyResult<Self> {
        let localizer = crate::localization::select(language)?;
        let will = will
            .map(|(t, p, q, r)| crate::localization::will(&localizer, t, p, q, r))
            .transpose()?;
        Ok(Self {
            localizer,
            cmd_tx: None,
            driver: None,
            events_rx: None,
            options: ConnectionOptions {
                session_expiry_interval,
                receive_maximum,
                max_packet_size,
                topic_alias_max,
                username,
                password,
                will,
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
