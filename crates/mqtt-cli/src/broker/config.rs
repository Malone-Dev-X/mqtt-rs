//! Configuration loading, CLI overrides, and security validation.

use std::path::PathBuf;

use mqtt_broker::BrokerConfig;

use super::args::BrokerArgs;
use crate::error::CliError;

/// Load --config as TOML or return the default broker configuration.
pub(crate) fn load_base_config(path: &Option<PathBuf>) -> Result<BrokerConfig, CliError> {
    let Some(p) = path else {
        return Ok(BrokerConfig::default());
    };
    let text = std::fs::read_to_string(p).map_err(|e| CliError::General(e.to_string()))?;
    toml::from_str(&text).map_err(|e| CliError::General(e.to_string()))
}

/// Apply CLI values over TOML while preserving TOML values when an option is omitted.
pub(crate) fn apply_cli_overrides(cfg: &mut BrokerConfig, args: &BrokerArgs) {
    if !args.listen.is_empty() {
        cfg.listeners.clone_from(&args.listen);
    }
    if let Some(max_clients) = args.max_clients {
        cfg.max_clients = max_clients;
    }
    if let Some(max_packet_size) = args.max_packet_size {
        cfg.max_packet_size = max_packet_size;
    }
    if let Some(topic_alias_max) = args.topic_alias_max {
        cfg.topic_alias_max = topic_alias_max;
    }
    if let Some(path) = &args.auth_file {
        cfg.auth_file = Some(path.to_string_lossy().into_owned());
    }
    if let Some(path) = &args.acl_file {
        cfg.acl_file = Some(path.to_string_lossy().into_owned());
    }
    if cfg
        .auth_file
        .as_deref()
        .is_some_and(|path| !path.trim().is_empty())
    {
        cfg.require_auth = true;
    }
    if let Some(path) = &args.tls_cert {
        cfg.tls_cert = Some(path.to_string_lossy().into_owned());
    }
    if let Some(path) = &args.tls_key {
        cfg.tls_key = Some(path.to_string_lossy().into_owned());
    }
    if let Some(path) = &args.tls_client_ca {
        cfg.tls_client_ca = Some(path.to_string_lossy().into_owned());
    }
    if let Some(rate) = args.publish_rate_limit_per_conn {
        cfg.publish_rate_limit_per_conn = Some(rate);
    }
    if let Some(rate) = args.publish_rate_limit_global {
        cfg.publish_rate_limit_global = Some(rate);
    }
    if let Some(addr) = args.ops_listen {
        cfg.ops_listen = Some(addr);
    }
    if let Some(path) = &args.ops_auth_token_file {
        cfg.ops_auth_token_file = Some(path.to_string_lossy().into_owned());
    }
    if let Some(path) = &args.ops_tls_cert {
        cfg.ops_tls_cert = Some(path.to_string_lossy().into_owned());
    }
    if let Some(path) = &args.ops_tls_key {
        cfg.ops_tls_key = Some(path.to_string_lossy().into_owned());
    }
}

/// Map the library's config validation failure to the specific CLI field.
pub(crate) fn validate_config(cfg: &BrokerConfig) -> Result<(), CliError> {
    cfg.validate().map_err(|error| {
        CliError::General(crate::i18n::detail("cli-invalid-config", error.field()))
    })
}

/// Check CLI security requirements before any configured listener is bound.
pub(crate) fn validate_security_mode(cfg: &BrokerConfig, production: bool) -> Result<(), CliError> {
    let has_auth_file = cfg
        .auth_file
        .as_deref()
        .is_some_and(|path| !path.trim().is_empty());
    if cfg.require_auth && !has_auth_file {
        return Err(CliError::Usage(crate::i18n::t(
            "cli-broker-auth-source-required",
        )));
    }
    if production && !cfg.is_production_safe() {
        return Err(CliError::Usage(crate::i18n::t(
            "cli-broker-production-unsafe",
        )));
    }
    Ok(())
}
