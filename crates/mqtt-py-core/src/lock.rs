//! Poisoned-lock recovery (pure logic, no pyo3).

use std::sync::Mutex;

/// FFI boundary: recover the inner value from poisoned locks without panicking.
pub fn lock_or_recover<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}
