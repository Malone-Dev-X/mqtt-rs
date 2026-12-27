//! Blocking MQTT client with a background Tokio runtime and per-instance language.

use crate::command::PycCommand;
use crate::connection_options::ConnectionOptions;
use crate::shared::Shared;
use mqtt_i18n::Localizer;
use pyo3::prelude::*;
use std::sync::{Arc, Condvar, Mutex};
use tokio::sync::mpsc as tokio_mpsc;

mod callbacks;
mod commands;
mod configuration;
mod connection;
mod control;

/// Blocking MQTT client; `connect()` starts the background event pump.
///
/// Diagnostic language is keyword-only and defaults to `en`. Supported tags
/// are `en` and `zh-CN`; `auto` snapshots standard locale environment
/// variables and the platform locale, excluding `MQTT_LANG`.
#[pyclass]
pub struct Client {
    localizer: Localizer,
    uri: String,
    /// Client identifier selected at construction; never localized.
    #[pyo3(get)]
    client_id: Option<String>,
    keep_alive: Option<u16>,
    options: ConnectionOptions,
    /// Bounded Python-to-background command channel.
    cmd_tx: Option<tokio_mpsc::Sender<PycCommand>>,
    driver: Option<crate::driver_control::DriverControl>,
    shared: Arc<Shared>,
}

#[pymethods]
impl Client {
    /// Construct without connecting; keyword-only settings are resolved before Will validation.
    #[new]
    #[expect(
        clippy::too_many_arguments,
        reason = "Preserve the public Python constructor's positional parameters"
    )]
    #[pyo3(signature = (uri, client_id = None, keep_alive = None, session_expiry_interval = None, receive_maximum = None, max_packet_size = None, topic_alias_max = None, username = None, password = None, will = None, *, language = "en", clean_start = None, persistence_path = None))]
    fn new(
        uri: &str,
        client_id: Option<String>,
        keep_alive: Option<u16>,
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
            uri: uri.to_string(),
            client_id,
            keep_alive,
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
            cmd_tx: None,
            driver: None,
            shared: Arc::new(Shared {
                on_message: Arc::new(Mutex::new(None)),
                on_connect: Arc::new(Mutex::new(None)),
                on_publish: Arc::new(Mutex::new(None)),
                on_subscribe: Arc::new(Mutex::new(None)),
                on_disconnect: Arc::new(Mutex::new(None)),
                on_log: Arc::new(Mutex::new(None)),
                worker: Arc::new(crate::callback_worker::Worker::start().map_err(|error| {
                    pyo3::exceptions::PyRuntimeError::new_err(error.to_string())
                })?),
                stop: Mutex::new(false),
                stop_cv: Condvar::new(),
            }),
        })
    }

    /// The immutable resolved language tag (`en` or `zh-CN`).
    #[getter]
    fn language(&self) -> &'static str {
        self.localizer.language().tag()
    }
}
