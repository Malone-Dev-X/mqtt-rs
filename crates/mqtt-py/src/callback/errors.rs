//! Typed errors retain localized diagnostics and ordered sanitized causes.

use mqtt_i18n::{Localizer, sanitize_diagnostic};
use mqtt_proto::qos::QoS;
use pyo3::prelude::*;

/// Thread-safe typed errors retain their `source()` chains across the bridge.
pub(crate) type AnyError = Box<dyn std::error::Error + Send + Sync>;

/// Invalid QoS with its original value and protocol cause.
#[derive(Debug)]
pub(crate) struct QosParseErr {
    pub(crate) value: u8,
    pub(crate) source: mqtt_proto::ProtoError,
}

impl std::fmt::Display for QosParseErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid qos {}: {}", self.value, self.source)
    }
}

impl std::error::Error for QosParseErr {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Parse QoS 0/1/2 strictly, retaining the protocol cause on failure.
pub(crate) fn parse_qos(b: u8) -> Result<QoS, QosParseErr> {
    QoS::parse_strict(b).map_err(|e| QosParseErr {
        value: b,
        source: e,
    })
}

/// Construct the localized disconnected `ConnectionError`.
pub(crate) fn publish_err(localizer: &Localizer) -> PyErr {
    PyErr::new::<pyo3::exceptions::PyConnectionError, _>(localizer.text("py-not-connected"))
}

/// Map a command-channel send failure: a full queue is backpressure, not a disconnect.
pub(crate) fn command_err<T>(
    localizer: &Localizer,
    error: tokio::sync::mpsc::error::TrySendError<T>,
) -> PyErr {
    match error {
        tokio::sync::mpsc::error::TrySendError::Full(_) => {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                localizer.text("py-command-queue-full"),
            )
        }
        tokio::sync::mpsc::error::TrySendError::Closed(_) => publish_err(localizer),
    }
}

/// Render a typed runtime error and preserve each original `__cause__`.
pub(crate) fn to_runtime_err(localizer: &Localizer, e: AnyError) -> PyErr {
    let top = PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(crate::diagnostics::error(
        localizer,
        e.as_ref(),
    ));
    attach_cause_chain(&top, &e);
    top
}

/// Render a typed connection error and preserve its original cause chain.
pub(crate) fn to_connection_err(localizer: &Localizer, e: AnyError) -> PyErr {
    let top = PyErr::new::<pyo3::exceptions::PyConnectionError, _>(crate::diagnostics::error(
        localizer,
        e.as_ref(),
    ));
    attach_cause_chain(&top, &e);
    top
}

/// Attach original source diagnostics in order as `RuntimeError` causes.
fn attach_cause_chain(top: &PyErr, e: &AnyError) {
    let mut msgs: Vec<String> = Vec::new();
    let mut cur: Option<&(dyn std::error::Error + 'static)> = e.source();
    while let Some(s) = cur {
        msgs.push(sanitize_diagnostic(&s.to_string()));
        cur = s.source();
    }
    if msgs.is_empty() {
        return;
    }
    Python::attach(|py| {
        let mut prev: Option<PyErr> = None;
        for m in msgs.iter().rev() {
            let lvl = PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(m.clone());
            lvl.set_cause(py, prev.take());
            prev = Some(lvl);
        }
        top.set_cause(py, prev);
    });
}
