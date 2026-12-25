//! Shutdown bypasses command capacity and acknowledges background runtime completion.

use mqtt_py_core::lock_or_recover;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::sync::watch;

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone)]
pub(crate) struct DriverControl {
    shutdown: watch::Sender<bool>,
    completion: Arc<(Mutex<bool>, Condvar)>,
    done: watch::Sender<bool>,
}

impl DriverControl {
    pub(crate) fn new() -> (Self, watch::Receiver<bool>) {
        let (shutdown, receiver) = watch::channel(false);
        let (done, _) = watch::channel(false);
        (
            Self {
                shutdown,
                completion: Arc::new((Mutex::new(false), Condvar::new())),
                done,
            },
            receiver,
        )
    }

    pub(crate) fn finish(&self) {
        *lock_or_recover(&self.completion.0) = true;
        self.completion.1.notify_all();
        self.done.send_replace(true);
    }

    pub(crate) fn request_shutdown(&self) {
        self.shutdown.send_replace(true);
    }

    pub(crate) fn stop(&self) -> bool {
        self.shutdown.send_replace(true);
        let done = lock_or_recover(&self.completion.0);
        self.completion
            .1
            .wait_timeout_while(done, SHUTDOWN_TIMEOUT, |done| !*done)
            .is_ok_and(|(done, _)| *done)
    }

    pub(crate) async fn stop_async(&self) -> bool {
        self.shutdown.send_replace(true);
        let mut done = self.done.subscribe();
        if *done.borrow_and_update() {
            return true;
        }
        let wait = async {
            loop {
                if *done.borrow_and_update() {
                    break;
                }
                if done.changed().await.is_err() {
                    break;
                }
            }
        };
        crate::async_util::timeout(SHUTDOWN_TIMEOUT, wait)
            .await
            .is_some()
            && *lock_or_recover(&self.completion.0)
    }
}
