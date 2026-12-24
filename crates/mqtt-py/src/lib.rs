//! Python clients, event streams, callback marshaling, and immutable localization.
//!
//! Protocol-independent helpers live in `mqtt-py-core`; this crate owns the FFI
//! boundary. Blocking waits use `Python::detach`, and no Python token crosses an
//! await. Callbacks attach to Python and contain arbitrary user exceptions.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod async_client;
mod callback;
mod callback_worker;
mod cmd_handler;
mod command;
mod connection_options;
mod diagnostics;
mod driver;
mod driver_control;
mod events;
mod localization;
mod message;
mod publish_helper;
mod queue;
mod shared;
mod sync_client;

use pyo3::prelude::*;
use pyo3::types::PyDict;

/// Drive a Tokio future on the host's asyncio bridge, initializing it lazily.
pub fn drive_future<F, T>(py: Python, fut: F) -> PyResult<T>
where
    F: std::future::Future<Output = PyResult<T>> + Send + 'static,
    T: Send + Sync + 'static,
{
    pyo3_async_runtimes::tokio::run(py, fut)
}

/// MQTT clients, messages, event streams, and one-shot publish helpers.
#[pymodule]
pub fn pyrs_mqtt(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<crate::sync_client::Client>()?;
    m.add_class::<crate::async_client::AsyncClient>()?;
    m.add_class::<crate::events::Events>()?;
    m.add_class::<crate::message::Message>()?;
    crate::publish_helper::register_publish_helpers(m)?;
    // The stub exposes SubscribeOptions; define the same TypedDict at runtime
    // so `from pyrs_mqtt import SubscribeOptions` works on every Python version.
    let globals = PyDict::new(m.py());
    m.py().run(
        c"from typing import Optional, TypedDict\n\
          SubscribeOptions = TypedDict('SubscribeOptions', {'qos': int, 'no_local': bool, \
          'retain_as_published': bool, 'retain_handling': int, 'subscription_id': Optional[int]}, \
          total=False)",
        Some(&globals),
        None,
    )?;
    if let Some(options) = globals.get_item("SubscribeOptions")? {
        m.add("SubscribeOptions", options)?;
    }
    // Keep the stub's `__all__` true at runtime.
    m.add(
        "__all__",
        vec![
            "Client",
            "AsyncClient",
            "Events",
            "Message",
            "publish",
            "SubscribeOptions",
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
