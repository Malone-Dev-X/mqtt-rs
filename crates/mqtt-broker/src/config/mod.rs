//! Broker runtime configuration, validation, and OTLP exporter settings.
//!
//! This module is private; supported configuration types are re-exported from the crate root.

mod broker;
mod error;
mod otlp;
mod otlp_validate;
mod reload;
mod safety;
#[cfg(test)]
mod tests;
mod types;
mod validate;

pub use broker::BrokerConfig;
pub use error::BrokerConfigError;
pub use otlp::OtlpConfig;
#[cfg(test)]
use std::time::Duration;
pub use types::{ListenerSecurityConfig, OverflowPolicy, StoreBackend};
