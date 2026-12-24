//! Shutdown bypasses command capacity and acknowledges background runtime completion.

use mqtt_py_core::lock_or_recover;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct DriverControl {
    shutdown: watch::Sender<bool>,
    completion: Arc<(Mutex<bool>, Condvar)>,
}

impl DriverControl {
    pub(crate) fn new() -> (Self, watch::Receiver<bool>) {
        let (shutdown, receiver) = watch::channel(false);
        (
            Self {
                shutdown,
                completion: Arc::new((Mutex::new(false), Condvar::new())),
            },
            receiver,
        )
    }

    pub(crate) fn finish(&self) {
        *lock_or_recover(&self.completion.0) = true;
        self.completion.1.notify_all();
    }

    pub(crate) fn stop(&self) -> bool {
        self.shutdown.send_replace(true);
        let done = lock_or_recover(&self.completion.0);
        self.completion
            .1
            .wait_timeout_while(done, Duration::from_secs(3), |done| !*done)
            .is_ok_and(|(done, _)| *done)
    }
}
