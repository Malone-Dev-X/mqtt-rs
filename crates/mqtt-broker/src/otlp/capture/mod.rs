//! Tracing layer that captures structured events and spans for the OTLP exporter.

mod convert;
mod fields;
mod layer;

use std::sync::{Arc, OnceLock, RwLock};

use crate::otlp::RuntimeInner;

static GLOBAL: OnceLock<RwLock<Option<Arc<RuntimeInner>>>> = OnceLock::new();

pub(crate) fn set_global(inner: Arc<RuntimeInner>) {
    let slot = GLOBAL.get_or_init(|| RwLock::new(None));
    *slot
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(inner);
}

/// Clear the global capture target only when it still points to `inner`, so an older
/// runtime shutdown cannot detach a newer replacement.
pub(crate) fn clear_global(inner: &Arc<RuntimeInner>) {
    let Some(slot) = GLOBAL.get() else {
        return;
    };
    let mut guard = slot
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if guard
        .as_ref()
        .is_some_and(|current| Arc::ptr_eq(current, inner))
    {
        *guard = None;
    }
}

pub(super) fn global_runtime() -> Option<Arc<RuntimeInner>> {
    GLOBAL
        .get()?
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

pub use layer::OtlpLayer;
