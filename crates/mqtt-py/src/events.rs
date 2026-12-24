//! Events delivered to Python; consume blocking reads with `asyncio.to_thread`.

use pyo3::prelude::*;
use std::sync::{Arc, Mutex};

use crate::message::Message;
use mqtt_py_core::lock_or_recover;

use mqtt_proto::Message as EngineMessage;

/// Connect and publish notifications go to callbacks only.
#[derive(Clone)]
pub(crate) enum PyEvent {
    Message(EngineMessage),
    Disconnected,
}

/// Blocking message stream consumed with `next()`.
#[pyclass]
pub struct Events {
    pub(crate) rx: Arc<Mutex<crate::queue::Receiver<PyEvent>>>,
}

#[pymethods]
impl Events {
    /// Wait for the next event, returning `None` when the event channel closes.
    ///
    /// A background disconnect yields an empty `Message`; connect and publish
    /// notifications use callbacks.
    fn next(&self, py: Python) -> Option<Message> {
        let rx = self.rx.clone();
        let ev = py.detach(move || lock_or_recover(rx.as_ref()).recv());
        ev.map(|ev| match ev {
            PyEvent::Message(m) => Message::from(&m),
            PyEvent::Disconnected => Message::default(),
        })
    }
}
