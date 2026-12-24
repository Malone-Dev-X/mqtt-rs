//! Application-supplied initial MQTT 5 authentication algorithms.

use crate::ClientError;
use bytes::Bytes;
use std::sync::Arc;

/// One connection attempt's algorithm state; never reused after reconnect.
/// Callbacks run synchronously and must return promptly without blocking I/O.
/// Callback errors terminate the handshake; the engine hides their contents.
pub trait AuthSession: Send {
    /// Initial CONNECT Authentication Data; at most 65535 bytes, empty bytes omit the property.
    fn initial_data(&mut self) -> Result<Bytes, ClientError>;
    /// Respond to a validated server AUTH challenge; response data is at most 65535 bytes.
    fn respond(&mut self, challenge: &[u8]) -> Result<Bytes, ClientError>;
    /// Verify final CONNACK Authentication Data before Session recovery or Connected.
    /// Missing data is an empty slice; applications must explicitly validate it.
    fn finish(&mut self, data: &[u8]) -> Result<(), ClientError>;
}

/// Authentication method and a factory that creates fresh state on every attempt.
#[derive(Clone)]
pub struct EnhancedAuth {
    method: String,
    factory: Arc<dyn Fn() -> Box<dyn AuthSession> + Send + Sync>,
}

impl EnhancedAuth {
    /// Create an enhanced-auth configuration with the given method name and
    /// a factory producing fresh state for every connection attempt.
    pub fn new(
        method: impl Into<String>,
        factory: impl Fn() -> Box<dyn AuthSession> + Send + Sync + 'static,
    ) -> Self {
        Self {
            method: method.into(),
            factory: Arc::new(factory),
        }
    }

    pub(crate) fn method(&self) -> &str {
        &self.method
    }

    pub(crate) fn start(&self) -> Box<dyn AuthSession> {
        (self.factory)()
    }
}

impl std::fmt::Debug for EnhancedAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EnhancedAuth").finish_non_exhaustive()
    }
}
