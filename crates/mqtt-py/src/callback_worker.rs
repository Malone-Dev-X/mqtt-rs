//! Serial bounded callbacks on a native worker, independent of the network runtime.

use mqtt_proto::Message;
use mqtt_py_core::lock_or_recover;
use pyo3::{Py, PyAny};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

pub(crate) type Slot = Arc<Mutex<Option<Py<PyAny>>>>;

pub(crate) enum Callback {
    Connect(Slot),
    Disconnect(Slot),
    Message(Slot, Message),
    Publish(Slot, Message),
    Subscribe(Slot, String, u8),
    Log(Slot, &'static str, String),
}

impl Callback {
    fn slot(&self) -> &Slot {
        match self {
            Self::Connect(slot)
            | Self::Disconnect(slot)
            | Self::Message(slot, _)
            | Self::Publish(slot, _)
            | Self::Subscribe(slot, _, _)
            | Self::Log(slot, _, _) => slot,
        }
    }

    fn bytes(&self) -> usize {
        core::mem::size_of::<Self>()
            + match self {
                Self::Message(_, message) | Self::Publish(_, message) => message.buffered_size(),
                Self::Subscribe(_, filter, _) => filter.len(),
                Self::Log(_, _, message) => message.len(),
                _ => 0,
            }
    }

    fn invoke(self) {
        match self {
            Self::Connect(slot) => crate::callback::invoke_on_connect(&slot),
            Self::Disconnect(slot) => crate::callback::invoke_on_disconnect(&slot),
            Self::Message(slot, message) => crate::callback::invoke_on_message(
                &slot,
                &crate::message::Message::from(&message),
                "message",
            ),
            Self::Publish(slot, message) => {
                crate::callback::invoke_on_publish(&slot, &crate::message::Message::from(&message))
            }
            Self::Subscribe(slot, filter, qos) => {
                crate::callback::invoke_on_subscribe(&slot, &filter, qos)
            }
            Self::Log(slot, level, message) => {
                crate::callback::invoke_on_log(&slot, level, &message)
            }
        }
    }
}

pub(crate) struct Worker {
    sender: crate::queue::Sender<Callback>,
    stopped: Arc<AtomicBool>,
}

impl Worker {
    pub(crate) fn start() -> std::io::Result<Self> {
        let (sender, receiver) = crate::queue::channel::<Callback>();
        let stopped = Arc::new(AtomicBool::new(false));
        let stop = stopped.clone();
        std::thread::Builder::new()
            .name("mqtt-rs-callback".into())
            .spawn(move || {
                while let Some(callback) = receiver.recv() {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    callback.invoke();
                }
            })?;
        Ok(Self { sender, stopped })
    }

    pub(crate) fn send(&self, callback: Callback) -> bool {
        if lock_or_recover(callback.slot()).is_none() {
            return true;
        }
        let bytes = callback.bytes();
        self.sender.send(callback, bytes)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Arbitrary Python code cannot be cancelled; discard pending work when it returns.
        self.stopped.store(true, Ordering::Release);
    }
}
