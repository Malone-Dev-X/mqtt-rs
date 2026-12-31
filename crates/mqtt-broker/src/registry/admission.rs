//! Serialize handoffs for one client ID without retaining idle client locks.

use std::sync::Arc;
use tokio::sync::{Mutex, OwnedMutexGuard};

use super::Registry;

pub(crate) struct AdmissionLease<'a> {
    registry: &'a Registry,
    client_id: String,
    mutex: Arc<Mutex<()>>,
    guard: Option<OwnedMutexGuard<()>>,
}

impl Registry {
    pub(crate) async fn admission(&self, client_id: &str) -> AdmissionLease<'_> {
        let mutex = self.admission_mutex(client_id);
        // Build the cleanup guard before awaiting so cancelling a queued waiter also
        // releases the map entry once no active lease or other waiter holds the lock.
        let mut lease = AdmissionLease {
            registry: self,
            client_id: client_id.to_owned(),
            mutex,
            guard: None,
        };
        let pending = lease.mutex.clone().lock_owned();
        lease.guard = Some(pending.await);
        lease
    }

    pub(crate) fn try_admission(&self, client_id: &str) -> Option<AdmissionLease<'_>> {
        let mutex = self.admission_mutex(client_id);
        let guard = mutex.clone().try_lock_owned().ok()?;
        Some(AdmissionLease {
            registry: self,
            client_id: client_id.to_owned(),
            mutex,
            guard: Some(guard),
        })
    }

    fn admission_mutex(&self, client_id: &str) -> Arc<Mutex<()>> {
        self.admissions
            .entry(client_id.to_owned())
            .or_default()
            .clone()
    }
}

impl Drop for AdmissionLease<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        // A waiting/new admission owns another Arc and must retain the same lock.
        self.registry
            .admissions
            .remove_if(&self.client_id, |_, mutex| {
                Arc::ptr_eq(mutex, &self.mutex) && Arc::strong_count(mutex) == 2
            });
    }
}
