//! Startup and reload construction of listener authentication, ACL, and TLS policy.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use mqtt_transport::{ListenerConfig, TlsAcceptorSlot};

use crate::auth::{Acl, AllowAllAcl, AllowAllAuth, Authenticator};
use crate::broker_shared::BrokerShared;
use crate::config::{BrokerConfig, ListenerSecurityConfig};
use crate::error::{BrokerError, BrokerProtocolError};

pub(crate) struct ListenerRuntimeSecurity {
    pub(crate) auth: Arc<dyn Authenticator>,
    pub(crate) acl: Arc<dyn Acl>,
}

pub(crate) struct RuntimeSecurity {
    global_auth: Arc<dyn Authenticator>,
    global_acl: Arc<dyn Acl>,
    listeners: HashMap<String, ListenerRuntimeSecurity>,
}

impl RuntimeSecurity {
    pub(crate) fn new(
        config: &BrokerConfig,
        global_auth: &Arc<dyn Authenticator>,
        global_acl: &Arc<dyn Acl>,
        injected_listeners: &HashMap<String, Arc<dyn Authenticator>>,
    ) -> Result<Self, BrokerError> {
        let mut listeners = HashMap::with_capacity(config.listeners.len());
        for listener in &config.listeners {
            let entry = config.listener_security.get(listener);
            let auth = listener_auth(listener, entry, global_auth, injected_listeners)?;
            listeners.insert(
                listener.clone(),
                ListenerRuntimeSecurity {
                    auth,
                    acl: Arc::clone(global_acl),
                },
            );
        }
        Ok(Self {
            global_auth: Arc::clone(global_auth),
            global_acl: Arc::clone(global_acl),
            listeners,
        })
    }

    pub(crate) fn resolve(&self, listener: Option<&str>) -> (Arc<dyn Authenticator>, Arc<dyn Acl>) {
        listener
            .and_then(|name| self.listeners.get(name))
            .map_or_else(
                || (Arc::clone(&self.global_auth), Arc::clone(&self.global_acl)),
                |entry| (Arc::clone(&entry.auth), Arc::clone(&entry.acl)),
            )
    }
}

fn listener_auth(
    listener: &str,
    entry: Option<&ListenerSecurityConfig>,
    global_auth: &Arc<dyn Authenticator>,
    injected_listeners: &HashMap<String, Arc<dyn Authenticator>>,
) -> Result<Arc<dyn Authenticator>, BrokerError> {
    if let Some(injected) = injected_listeners.get(listener) {
        return Ok(Arc::clone(injected));
    }
    let Some(entry) = entry else {
        return Ok(Arc::clone(global_auth));
    };
    if let Some(path) = entry.auth_file.as_deref().filter(|p| !p.trim().is_empty()) {
        return crate::auth_file::load_auth_file(Path::new(path));
    }
    if entry.require_auth == Some(false) {
        return Ok(Arc::new(AllowAllAuth));
    }
    Ok(Arc::clone(global_auth))
}

pub(crate) type LoadedGlobalSecurity = (Arc<dyn Authenticator>, Arc<dyn Acl>);

pub(crate) fn load_global_security(
    config: &BrokerConfig,
    injected_auth: Option<&Arc<dyn Authenticator>>,
    injected_acl: Option<&Arc<dyn Acl>>,
) -> Result<LoadedGlobalSecurity, BrokerError> {
    let auth: Arc<dyn Authenticator> = if let Some(auth) = injected_auth {
        Arc::clone(auth)
    } else {
        match &config.auth_file {
            Some(path) if !path.trim().is_empty() => {
                crate::auth_file::load_auth_file(Path::new(path))?
            }
            _ => Arc::new(AllowAllAuth),
        }
    };
    let acl: Arc<dyn Acl> = if let Some(acl) = injected_acl {
        Arc::clone(acl)
    } else {
        match &config.acl_file {
            Some(path) if !path.trim().is_empty() => {
                Arc::new(crate::acl_file::load_acl_file(Path::new(path))?)
            }
            _ => Arc::new(AllowAllAcl),
        }
    };
    Ok((auth, acl))
}

fn read_tls(path: &str) -> Result<Vec<u8>, BrokerError> {
    std::fs::read(path).map_err(|_| BrokerError::Protocol(BrokerProtocolError::InvalidReloadConfig))
}

fn effective_tls_path(
    entry: Option<&ListenerSecurityConfig>,
    field: fn(&ListenerSecurityConfig) -> &Option<String>,
    global: &Option<String>,
) -> Option<String> {
    entry
        .and_then(|override_entry| field(override_entry).clone())
        .or_else(|| global.clone())
}

/// Resolve inherited TLS material for one listener from the current configuration.
pub(crate) fn listener_tls_config(
    config: &BrokerConfig,
    listener: &str,
) -> Result<ListenerConfig, BrokerError> {
    let entry = config.listener_security.get(listener);
    let cert = effective_tls_path(entry, |e| &e.tls_cert, &config.tls_cert).ok_or(
        BrokerError::Protocol(BrokerProtocolError::InvalidReloadConfig),
    )?;
    let key = effective_tls_path(entry, |e| &e.tls_key, &config.tls_key).ok_or(
        BrokerError::Protocol(BrokerProtocolError::InvalidReloadConfig),
    )?;
    let client_ca = effective_tls_path(entry, |e| &e.tls_client_ca, &config.tls_client_ca);
    Ok(ListenerConfig {
        cert_pem: Some(read_tls(&cert)?),
        key_pem: Some(read_tls(&key)?),
        client_ca_pem: client_ca.as_deref().map(read_tls).transpose()?,
    })
}

impl BrokerShared {
    /// Return the authenticator and ACL bound to a listener, falling back to the active global policy.
    pub(crate) fn listener_security(
        &self,
        listener: Option<&str>,
    ) -> (Arc<dyn Authenticator>, Arc<dyn Acl>) {
        self.listener_security.read().map_or_else(
            |_| (Arc::clone(&self.auth), Arc::clone(&self.acl)),
            |runtime| runtime.resolve(listener),
        )
    }

    /// Return the active global ACL, including a successful runtime reload.
    pub(crate) fn current_acl(&self) -> Arc<dyn Acl> {
        self.listener_security.read().map_or_else(
            |_| Arc::clone(&self.acl),
            |runtime| Arc::clone(&runtime.global_acl),
        )
    }

    /// Register the replaceable acceptor of a bound TLS listener for hot reload.
    pub fn register_tls_acceptor(
        &self,
        listener_uri: impl Into<String>,
        acceptor: TlsAcceptorSlot,
    ) {
        self.tls_slots
            .write()
            .unwrap_or_else(|lock| lock.into_inner())
            .insert(listener_uri.into(), acceptor);
    }

    /// Atomically load and apply runtime security policy; invalid changes leave the old policy intact.
    ///
    /// Listener bindings and the configured listener set remain fixed. New connections use the
    /// validated authentication, ACL, and TLS material; existing connections keep their policy.
    /// Changing any startup-only setting (limits, protocol capabilities, storage, worker,
    /// operations, or OTLP configuration) is rejected.
    ///
    /// # Errors
    /// Returns a broker error when the reload changes listeners or any startup-only setting,
    /// fails validation, or cannot load an auth, ACL, or TLS file.
    pub fn apply_reload(&self, config: &BrokerConfig) -> Result<(), BrokerError> {
        let invalid = || BrokerError::Protocol(BrokerProtocolError::InvalidReloadConfig);
        if !self.config.fixed_reload_settings_match(config) {
            return Err(invalid());
        }
        let injected: std::collections::HashSet<String> =
            self.injected_listener_auth.keys().cloned().collect();
        // Config validation still rejects unknown listener overrides.
        config
            .validate_with_injected_listeners(&injected)
            .map_err(|_| invalid())?;
        let (global_auth, global_acl) = load_global_security(
            config,
            self.injected_global_auth.as_ref(),
            self.injected_global_acl.as_ref(),
        )?;
        let next = RuntimeSecurity::new(
            config,
            &global_auth,
            &global_acl,
            &self.injected_listener_auth,
        )?;
        let mut tls_updates = Vec::new();
        {
            let slots = self.tls_slots.read().map_err(|_| invalid())?.clone();
            for (listener, slot) in slots {
                let material = listener_tls_config(config, &listener)?;
                let prepared = TlsAcceptorSlot::prepare(&material)?;
                tls_updates.push((slot, prepared));
            }
        }
        let mut runtime = self.listener_security.write().map_err(|_| invalid())?;
        *runtime = next;
        drop(runtime);
        for (slot, prepared) in tls_updates {
            slot.install(prepared);
        }
        Ok(())
    }
}

impl BrokerShared {
    /// Library production guard, recognizing explicitly injected authenticators and ACLs.
    pub(crate) fn is_production_safe(&self) -> bool {
        let injected_listeners: std::collections::HashSet<String> =
            self.injected_listener_auth.keys().cloned().collect();
        self.config.is_production_safe_with_injected(
            self.injected_global_auth.is_some(),
            self.injected_global_acl.is_some(),
            &injected_listeners,
        )
    }
}
