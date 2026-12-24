//! mqtt-py-core: pure mqtt-py logic (no pyo3; testable without an interpreter).
//!
//! Responsibility: **interpreter-independent** Python binding logic:
//! v5 property construction / User Property extraction, protocol-version parsing,
//! and poisoned-lock recovery, testable without Python;
//! FFI boundaries (GIL / `PyErr` / `#[pyclass]`) remain in `mqtt-py`.
//!
//! **No pyo3 dependency**; `mqtt-py` calls these functions through a normal dependency.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod lock;
mod props;

#[cfg(test)]
mod tests;

pub use lock::lock_or_recover;
pub use props::{build_props, parse_protocol_version, user_props};
