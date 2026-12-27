//! Listener classification and the production-safety guard (ADR-0015).

use mqtt_transport::{MqttUri, Scheme};

use super::BrokerConfig;

impl BrokerConfig {
    /// Non-loopback plaintext listener: CLI chooses warning versus note severity (ADR-0015 production risk).
    pub fn has_external_plaintext_listener(&self) -> bool {
        self.listeners
            .iter()
            .any(|listener| is_plaintext_listener(listener) && !is_loopback_listener(listener))
    }

    /// Production safety guard (ADR-0015): defaults (`require_auth=false`) are **unsafe** for production
    /// (allow-all authentication and possible public plaintext exposure); explicitly harden them.
    ///
    /// Production-safe only when authentication and ACL files are configured and every listener is
    /// either loopback plaintext or TLS with a certificate and key.
    pub fn is_production_safe(&self) -> bool {
        self.is_production_safe_with_injected(false, false, &std::collections::HashSet::new())
    }

    pub(crate) fn is_production_safe_with_injected(
        &self,
        injected_global_auth: bool,
        injected_global_acl: bool,
        injected_listeners: &std::collections::HashSet<String>,
    ) -> bool {
        let configured =
            |path: &Option<String>| path.as_deref().is_some_and(|p| !p.trim().is_empty());
        if (!configured(&self.acl_file) && !injected_global_acl) || self.listeners.is_empty() {
            return false;
        }
        if let Some(ops) = self.ops_listen
            && !ops.ip().is_loopback()
        {
            let ops_token = self
                .ops_auth_token_file
                .as_deref()
                .is_some_and(|path| !path.trim().is_empty());
            let ops_tls = configured(&self.ops_tls_cert) && configured(&self.ops_tls_key);
            if !ops_token || !ops_tls {
                return false;
            }
        }
        let global_auth =
            self.require_auth && (configured(&self.auth_file) || injected_global_auth);
        let has_tls_material = configured(&self.tls_cert) && configured(&self.tls_key);
        self.listeners.iter().all(|listener| {
            let security = self.listener_security.get(listener);
            let listener_has_tls_material = security
                .and_then(|entry| {
                    (configured(&entry.tls_cert) && configured(&entry.tls_key)).then_some(true)
                })
                .unwrap_or(has_tls_material);
            let listener_has_auth = if injected_listeners.contains(listener) {
                true
            } else {
                security
                    .and_then(|entry| match entry.require_auth {
                        Some(true) => Some(
                            entry
                                .auth_file
                                .as_deref()
                                .is_some_and(|path| !path.trim().is_empty())
                                || configured(&self.auth_file)
                                || injected_global_auth,
                        ),
                        Some(false) => Some(false),
                        None => None,
                    })
                    .unwrap_or(global_auth)
            };
            if !listener_has_auth {
                return false;
            }
            if is_plaintext_listener(listener) {
                is_loopback_listener(listener)
            } else if is_tls_listener(listener) {
                listener_has_tls_material
            } else {
                false
            }
        })
    }
}

/// Transport scheme of a listener URL; invalid URLs classify as neither plaintext nor TLS.
fn listener_scheme(url: &str) -> Option<Scheme> {
    MqttUri::parse(url).ok().map(|uri| uri.scheme)
}

fn is_plaintext_listener(url: &str) -> bool {
    matches!(listener_scheme(url), Some(Scheme::Tcp | Scheme::Ws))
}

fn is_tls_listener(url: &str) -> bool {
    matches!(listener_scheme(url), Some(Scheme::Tls | Scheme::Wss))
}

/// Whether a listener URL binds loopback (`mqtt://127.0.0.1:1883` / `mqtts://localhost:8883`).
fn is_loopback_listener(url: &str) -> bool {
    MqttUri::parse(url).is_ok_and(|uri| {
        matches!(
            uri.host.as_str(),
            "127.0.0.1" | "localhost" | "[::1]" | "::1"
        )
    })
}
