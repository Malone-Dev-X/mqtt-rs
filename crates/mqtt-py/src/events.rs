//! Native asyncio event stream delivered to Python.

use pyo3::prelude::*;
use std::sync::Arc;

use crate::message::Message;
use crate::queue::AsyncReceiver;

use mqtt_proto::Message as EngineMessage;

/// Connect and publish notifications go to callbacks only.
#[derive(Clone)]
pub(crate) enum PyEvent {
    Message(EngineMessage),
    Disconnected,
}

fn into_message(event: PyEvent) -> Message {
    match event {
        PyEvent::Message(message) => Message::from(&message),
        PyEvent::Disconnected => Message::default(),
    }
}

/// Asynchronous message stream consumed with `await next()` or `async for`.
#[pyclass]
pub struct Events {
    pub(crate) rx: Arc<tokio::sync::Mutex<AsyncReceiver<PyEvent>>>,
}

impl Events {
    async fn receive(&self) -> Option<Message> {
        let mut receiver = self.rx.lock().await;
        receiver.recv().await.map(into_message)
    }
}

#[pymethods]
impl Events {
    /// Wait for the next event, returning `None` when the event channel closes.
    ///
    /// A background disconnect yields an empty `Message`; connect and publish
    /// notifications use callbacks.
    async fn next(&self) -> Option<Message> {
        self.receive().await
    }

    /// Return this asynchronous iterator.
    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Wait for the next event; raise `StopAsyncIteration` after the channel closes.
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let rx = Arc::clone(&self.rx);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let event = {
                let mut receiver = rx.lock().await;
                receiver.recv().await
            };
            Python::attach(|py| match event {
                Some(event) => Py::new(py, into_message(event)),
                None => Err(pyo3::exceptions::PyStopAsyncIteration::new_err(())),
            })
        })
    }
}
