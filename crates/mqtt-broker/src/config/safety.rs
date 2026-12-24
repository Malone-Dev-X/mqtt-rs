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
        let configured =
            |path: &Option<String>| path.as_deref().is_some_and(|p| !p.trim().is_empty());
        if !self.require_auth || !configured(&self.auth_file) || !configured(&self.acl_file) {
            return false;
        }
        if self.listeners.is_empty() {
            return false;
        }
        let has_tls_material = configured(&self.tls_cert) && configured(&self.tls_key);
        self.listeners.iter().all(|listener| {
            if is_plaintext_listener(listener) {
                is_loopback_listener(listener)
            } else if is_tls_listener(listener) {
                has_tls_material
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
