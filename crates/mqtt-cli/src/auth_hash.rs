//! Generate a salted, iterated SHA-256 credential entry for `--auth-file`.

use clap::Args;

use crate::exit::OK;

/// `auth-hash` command arguments.
#[derive(Debug, Args)]
pub struct AuthHashArgs {
    /// Username for the generated entry.
    pub user: String,
    /// Password to hash; the plaintext is only used to derive the stored hash.
    pub password: String,
    /// Key-schedule iterations (defaults to the broker default).
    #[arg(long, default_value_t = mqtt_broker::auth_hash::AUTH_HASH_ITERATIONS)]
    pub iterations: u32,
}

/// Print a single hashed user entry (JSON) on stdout, ready to paste into an
/// auth file's `users` array.
pub fn run(a: &AuthHashArgs) -> u8 {
    let entry = mqtt_broker::auth_hash::new_auth_entry(&a.user, &a.password, a.iterations);
    let pretty = serde_json::to_string_pretty(&entry).unwrap_or_else(|_| entry.to_string());
    println!("{pretty}");
    OK
}
