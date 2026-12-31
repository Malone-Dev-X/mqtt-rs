//! `--auth-file` credentials: `Authenticator` matches a user against a stored
//! salted, iterated SHA-256 password hash ([`crate::auth_hash`]) in constant time.
//!
//! File format (JSON):
//! ```json
//! { "users": [
//!   { "user": "alice", "salt": "…hex…", "iterations": 100000, "hash": "…hex…" },
//!   { "user": "bob",  "salt": "…hex…", "iterations": 100000, "hash": "…hex…" }
//! ] }
//! ```
//!
//! Security: entries store only the salt and hash — never the plaintext password.
//! Generate entries with `mqtt auth-hash`. A legacy plaintext `password` field is
//! rejected so the file can be regenerated. Use `chmod 600`; never commit it.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use mqtt_proto::packet::Connect;

use crate::auth::{AuthResult, Authenticator};
use crate::auth_hash::{AUTH_HASH_ITERATIONS, constant_time_eq, hex_decode, iterated_sha256};
use crate::error::{BrokerError, BrokerProtocolError};

/// One stored user entry: a salted, iterated-SHA-256 hash of the password.
#[derive(Debug, Clone)]
pub(crate) struct AuthEntry {
    user: String,
    salt: Vec<u8>,
    iterations: u32,
    hash: Vec<u8>,
    groups: Vec<String>,
}

/// `--auth-file` credentials: exact per-user credential matching.
#[derive(Debug)]
pub struct UserListAuth {
    users: Vec<AuthEntry>,
}

impl Authenticator for UserListAuth {
    fn authenticate(&self, connect: &Connect) -> AuthResult {
        let Some(username) = connect.username.as_deref() else {
            return AuthResult::Reject;
        };
        let Some(password) = connect.password.as_ref() else {
            return AuthResult::Reject;
        };
        match self.users.iter().find(|entry| entry.user == username) {
            Some(entry) => {
                let candidate = iterated_sha256(&entry.salt, password, entry.iterations);
                if constant_time_eq(&candidate, &entry.hash) {
                    AuthResult::Allow
                } else {
                    AuthResult::Reject
                }
            }
            None => AuthResult::Reject,
        }
    }

    fn identity_groups(&self, _connect: &Connect, principal: &str) -> Vec<String> {
        self.users
            .iter()
            .find(|entry| entry.user == principal)
            .map(|entry| entry.groups.clone())
            .unwrap_or_default()
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    users: Vec<ProfileEntry>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileEntry {
    user: String,
    salt: Option<String>,
    iterations: Option<u32>,
    hash: Option<String>,
    /// Legacy plaintext password field. Its presence is a hard error so the
    /// file is regenerated with `mqtt auth-hash` (salted hash, no plaintext).
    password: Option<String>,
    #[serde(default)]
    groups: Vec<String>,
}

/// Read and parse `--auth-file` (unreadable path / invalid JSON → typed `BrokerError`).
///
/// # Errors
/// - Read failure / invalid JSON / empty users / legacy plaintext / malformed entry
///   → [`BrokerError::Protocol`] (context; see module docs).
pub fn load_auth_file(path: &Path) -> Result<Arc<dyn Authenticator>, BrokerError> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| BrokerError::Protocol(BrokerProtocolError::AuthFileRead(error)))?;
    let profile: ProfileFile = serde_json::from_str(&text)
        .map_err(|error| BrokerError::Protocol(BrokerProtocolError::AuthFileJson(error)))?;
    if profile.users.is_empty() {
        return Err(BrokerError::Protocol(
            BrokerProtocolError::AuthFileEmptyUsers,
        ));
    }
    let mut users = Vec::with_capacity(profile.users.len());
    let mut seen = HashSet::with_capacity(profile.users.len());
    for entry in profile.users {
        let entry = entry.to_auth_entry()?;
        if !seen.insert(entry.user.clone()) {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::AuthFileDuplicateUser { user: entry.user },
            ));
        }
        users.push(entry);
    }
    Ok(Arc::new(UserListAuth { users }))
}

impl ProfileEntry {
    fn to_auth_entry(&self) -> Result<AuthEntry, BrokerError> {
        if self.user.is_empty() || self.user.trim() != self.user {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::AuthFileInvalidUser {
                    user: self.user.clone(),
                },
            ));
        }
        if self.password.is_some() {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::AuthFileLegacyPlaintext {
                    user: self.user.clone(),
                },
            ));
        }
        let Some(salt_hex) = self.salt.as_deref() else {
            return Err(self.malformed());
        };
        let Some(hash_hex) = self.hash.as_deref() else {
            return Err(self.malformed());
        };
        let salt =
            hex_decode(salt_hex).map_err(|_| BrokerError::Protocol(self.malformed_variant()))?;
        if salt.is_empty() {
            return Err(self.malformed());
        }
        let hash =
            hex_decode(hash_hex).map_err(|_| BrokerError::Protocol(self.malformed_variant()))?;
        if hash.is_empty() {
            return Err(self.malformed());
        }
        let iterations = self.iterations.unwrap_or(AUTH_HASH_ITERATIONS);
        if iterations == 0 {
            return Err(self.malformed());
        }
        let mut seen = HashSet::with_capacity(self.groups.len());
        for group in &self.groups {
            if group.is_empty() || group.trim() != group || !seen.insert(group.as_str()) {
                return Err(BrokerError::Protocol(
                    BrokerProtocolError::AuthFileInvalidGroup {
                        user: self.user.clone(),
                        group: group.clone(),
                    },
                ));
            }
        }
        Ok(AuthEntry {
            user: self.user.clone(),
            salt,
            iterations,
            hash,
            groups: self.groups.clone(),
        })
    }

    fn malformed(&self) -> BrokerError {
        BrokerError::Protocol(BrokerProtocolError::AuthFileMalformedEntry {
            user: self.user.clone(),
        })
    }

    fn malformed_variant(&self) -> BrokerProtocolError {
        BrokerProtocolError::AuthFileMalformedEntry {
            user: self.user.clone(),
        }
    }
}

#[cfg(test)]
mod tests;
