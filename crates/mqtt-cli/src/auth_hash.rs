//! Generate a salted, iterated SHA-256 credential entry for `--auth-file`.

use clap::Args;

use crate::error::CliError;

/// `auth-hash` command arguments.
#[derive(Debug, Args)]
pub struct AuthHashArgs {
    /// Username for the generated entry.
    pub user: String,
    /// Password to hash; the plaintext is only used to derive the stored hash.
    pub password: String,
    /// Key-schedule iterations (defaults to the broker default).
    #[arg(long, default_value_t = mqtt_broker::AUTH_HASH_ITERATIONS)]
    pub iterations: u32,
}

/// Print a single hashed user entry (JSON) on stdout, ready to paste into an
/// auth file's `users` array.
///
/// # Errors
/// Returns a usage error when the username is empty or has surrounding
/// whitespace (matching the `--auth-file` loader's validation) or when the
/// iteration count is zero.
pub fn run(a: &AuthHashArgs) -> Result<(), CliError> {
    if a.user.is_empty() || a.user.trim() != a.user {
        return Err(CliError::Usage(crate::i18n::t(
            "cli-auth-hash-invalid-user",
        )));
    }
    if a.iterations == 0 {
        return Err(CliError::Usage(crate::i18n::t(
            "cli-auth-hash-invalid-iterations",
        )));
    }
    let entry = mqtt_broker::new_auth_entry(&a.user, &a.password, a.iterations);
    let pretty = serde_json::to_string_pretty(&entry).unwrap_or_else(|_| entry.to_string());
    println!("{pretty}");
    Ok(())
}
