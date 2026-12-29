//! Manage connection profiles persisted as TOML.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};

use crate::error::CliError;

/// Configuration command arguments.
#[derive(Debug, Args)]
pub struct ConfigArgs {
    /// Profile operation.
    #[command(subcommand)]
    pub action: ConfigAction,
}

/// Connection profile operations.
#[derive(Debug, Subcommand)]
pub enum ConfigAction {
    /// Add or update a profile.
    Add(ProfileSpec),
    /// List profiles.
    List,
    /// Remove a profile.
    Remove {
        /// Profile name.
        name: String,
    },
    /// Set the default profile.
    Use {
        /// Profile name.
        name: String,
    },
}

/// Profile definition and TOML fields.
#[derive(Debug, Args, Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ProfileSpec {
    /// Profile name.
    pub name: String,
    /// Connection URI.
    #[arg(short, long)]
    pub uri: String,
    /// CA certificate file.
    #[arg(long)]
    pub ca: Option<PathBuf>,
    /// Client certificate file.
    #[arg(long)]
    pub cert: Option<PathBuf>,
    /// Client private key file.
    #[arg(long)]
    pub key: Option<PathBuf>,
    /// User name.
    #[arg(long)]
    pub username: Option<String>,
}

/// Top-level configuration file.
#[derive(Debug, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ConfigFile {
    /// Default profile.
    pub default: Option<String>,
    /// Named profiles.
    pub profiles: BTreeMap<String, ProfileSpec>,
}

impl ConfigFile {
    /// Load from disk; missing files produce an empty configuration.
    ///
    /// # Errors
    /// Return [`CliError`] for read failures or malformed TOML.
    pub fn load(path: &Path) -> Result<Self, CliError> {
        match std::fs::read_to_string(path) {
            Ok(text) => toml::from_str(&text).map_err(|e| CliError::General(e.to_string())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(CliError::General(e.to_string())),
        }
    }

    /// Save to disk.
    ///
    /// # Errors
    /// Return [`CliError`] for serialization or write failures.
    pub fn save(&self, path: &Path) -> Result<(), CliError> {
        let text = toml::to_string_pretty(self).map_err(|e| CliError::General(e.to_string()))?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| CliError::General(e.to_string()))?;
        }
        std::fs::write(path, text).map_err(|e| CliError::General(e.to_string()))
    }

    /// Add or replace a profile.
    pub fn add(&mut self, mut spec: ProfileSpec) {
        spec.name = spec.name.trim().to_string();
        self.profiles.insert(spec.name.clone(), spec);
    }

    /// Look up a profile by name.
    ///
    /// # Errors
    /// Return a usage error when the profile does not exist.
    pub fn profile(&self, name: &str) -> Result<&ProfileSpec, CliError> {
        self.profiles
            .get(name)
            .ok_or_else(|| CliError::Usage(crate::i18n::detail("cli-no-profile", name)))
    }
}

/// Execute the requested profile operation.
///
/// # Errors
/// Return [`CliError`] for configuration I/O failures or missing profiles.
pub fn run(args: &ConfigArgs, path: &Path) -> Result<(), CliError> {
    let mut cfg = ConfigFile::load(path)?;
    match &args.action {
        ConfigAction::Add(spec) => {
            cfg.add(spec.clone());
            cfg.save(path)?;
            crate::i18n::status(&crate::i18n::detail("cli-profile-added", spec.name.trim()));
        }
        ConfigAction::List => {
            println!("{}", toml::to_string_pretty(&cfg).unwrap_or_default());
        }
        ConfigAction::Remove { name } => {
            if cfg.profiles.remove(name).is_none() {
                return Err(CliError::Usage(crate::i18n::detail("cli-no-profile", name)));
            }
            if cfg.default.as_deref() == Some(name.as_str()) {
                cfg.default = None;
            }
            cfg.save(path)?;
            crate::i18n::status(&crate::i18n::detail("cli-profile-removed", name));
        }
        ConfigAction::Use { name } => {
            if !cfg.profiles.contains_key(name) {
                return Err(CliError::Usage(crate::i18n::detail("cli-no-profile", name)));
            }
            cfg.default = Some(name.clone());
            cfg.save(path)?;
            crate::i18n::status(&crate::i18n::detail("cli-profile-default", name));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
