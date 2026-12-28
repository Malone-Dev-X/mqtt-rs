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

pub(super) fn global_runtime() -> Option<Arc<RuntimeInner>> {
    GLOBAL
        .get()?
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

pub use layer::OtlpLayer;
