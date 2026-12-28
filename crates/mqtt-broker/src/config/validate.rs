//! Cross-field validation for [`BrokerConfig`].

use std::collections::HashSet;

use super::broker::BrokerConfig;
use super::error::BrokerConfigError;

impl BrokerConfig {
    /// Validate configuration consistency (reject invalid combinations).
    ///
    /// # Errors
    /// Return the first invalid entry, with both a display message and its
    /// [`BrokerConfigError::field`] name.
    pub fn validate(&self) -> Result<(), BrokerConfigError> {
        self.validate_with_injected_listeners(&HashSet::new())
    }

    pub(crate) fn validate_with_injected_listeners(
        &self,
        injected: &HashSet<String>,
    ) -> Result<(), BrokerConfigError> {
        if self.max_clients == 0 {
            return Err(BrokerConfigError::MaxClients);
        }
        if self.max_pending_connections == 0 {
            return Err(BrokerConfigError::MaxPendingConnections);
        }
        if self.outbound_queue == 0 {
            return Err(BrokerConfigError::OutboundQueue);
        }
        if self.max_outbound_entries == 0 {
            return Err(BrokerConfigError::MaxOutboundEntries);
        }
        if self.outbound_queue_max_bytes == 0 || self.outbound_queue_max_bytes > u32::MAX as usize {
            return Err(BrokerConfigError::OutboundQueueMaxBytes);
        }
        if self.max_packet_size == 0 {
            return Err(BrokerConfigError::MaxPacketSize);
        }
        if self.receive_maximum == 0 {
            return Err(BrokerConfigError::ReceiveMaximum);
        }
        if self.max_subscriptions == 0 {
            return Err(BrokerConfigError::MaxSubscriptions);
        }
        if self.expiry_sweep_interval.is_zero() {
            return Err(BrokerConfigError::ExpirySweepInterval);
        }
        if (self.tls_cert.is_some()) != (self.tls_key.is_some()) {
            return Err(BrokerConfigError::TlsMaterialPair);
        }
        for (listener, security) in &self.listener_security {
            if !self.listeners.contains(listener) {
                return Err(BrokerConfigError::UnknownListenerOverride(listener.clone()));
            }
            if (security.tls_cert.is_some()) != (security.tls_key.is_some()) {
                return Err(BrokerConfigError::TlsMaterialPair);
            }
            if security.require_auth == Some(true)
                && !injected.contains(listener)
                && !security
                    .auth_file
                    .as_deref()
                    .is_some_and(|path| !path.trim().is_empty())
                && !self
                    .auth_file
                    .as_deref()
                    .is_some_and(|path| !path.trim().is_empty())
            {
                return Err(BrokerConfigError::ListenerAuthSource);
            }
        }
        let ops_cert = self
            .ops_tls_cert
            .as_deref()
            .filter(|path| !path.trim().is_empty());
        let ops_key = self
            .ops_tls_key
            .as_deref()
            .filter(|path| !path.trim().is_empty());
        if ops_cert.is_some() != ops_key.is_some() {
            return Err(BrokerConfigError::OpsTlsMaterialPair);
        }
        if self
            .ops_auth_token_file
            .as_deref()
            .is_some_and(|path| path.trim().is_empty())
        {
            return Err(BrokerConfigError::OpsAuthTokenFile);
        }
        if let Some(otlp) = &self.otlp {
            otlp.validate()?;
        }
        Ok(())
    }
}
