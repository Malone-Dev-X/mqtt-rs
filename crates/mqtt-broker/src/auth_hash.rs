//! Salted, iterated SHA-256 credential hashing for `--auth-file`.
//!
//! Passwords are never stored in plaintext: each user entry carries a random
//! 16-byte salt and an iteration count, and the stored value is
//! `iterated_sha256(salt, password, iterations)`. Verification recomputes the
//! candidate hash and compares it against the stored hash in constant time so
//! the comparison does not leak the match position through timing.

use std::error::Error;

use sha2::{Digest, Sha256};

/// Default iteration count for the iterated-SHA-256 key schedule.
pub const AUTH_HASH_ITERATIONS: u32 = 100_000;

/// Salt length in bytes.
pub(crate) const SALT_LEN: usize = 16;

/// `iterated_sha256(salt, password, n)` = SHA-256 applied `n` times to `salt || password`.
///
/// `n >= 1`; the first application is `SHA256(salt || password)`.
pub(crate) fn iterated_sha256(salt: &[u8], password: &[u8], iterations: u32) -> Vec<u8> {
    let iterations = iterations.max(1);
    let mut hasher = Sha256::new();
    hasher.update(salt);
    hasher.update(password);
    let mut current = hasher.finalize().to_vec();
    for _ in 1..iterations {
        let mut next = Sha256::new();
        next.update(&current);
        current = next.finalize().to_vec();
    }
    current
}

/// Generate a cryptographically random salt.
pub(crate) fn generate_salt() -> Vec<u8> {
    let head = rand::random::<u64>().to_le_bytes();
    let tail = rand::random::<u64>().to_le_bytes();
    let mut salt = [0u8; SALT_LEN];
    salt[..8].copy_from_slice(&head);
    salt[8..].copy_from_slice(&tail);
    salt.to_vec()
}

/// Compute a credential entry (JSON object) for a user/password pair.
///
/// Returns `{ "user", "salt", "iterations", "hash" }` with `salt` and `hash`
/// hex-encoded. Iteration counts below 1 are clamped to 1 so the stored value
/// always matches the key schedule actually applied. Use this to build
/// `--auth-file` contents.
pub fn new_auth_entry(user: &str, password: &str, iterations: u32) -> serde_json::Value {
    let iterations = iterations.max(1);
    let salt = generate_salt();
    let hash = iterated_sha256(&salt, password.as_bytes(), iterations);
    serde_json::json!({
        "user": user,
        "salt": hex_encode(&salt),
        "iterations": iterations,
        "hash": hex_encode(&hash),
    })
}

/// Encode bytes as lowercase hex.
pub(crate) fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(*byte >> 4) as usize] as char);
        out.push(HEX[(*byte & 0x0f) as usize] as char);
    }
    out
}

/// Decode a hex string (optional surrounding whitespace; upper or lower case).
pub(crate) fn hex_decode(input: &str) -> Result<Vec<u8>, Box<dyn Error + Send + Sync>> {
    let input = input.trim();
    if input.is_empty() || !input.len().is_multiple_of(2) {
        return Err("hex string must be nonempty and even-length".into());
    }
    let value_of = |byte: u8| -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(input.len() / 2);
    let (pairs, _remainder) = input.as_bytes().as_chunks::<2>();
    for pair in pairs {
        let hi = value_of(pair[0]).ok_or_else(|| "invalid hex digit".to_string())?;
        let lo = value_of(pair[1]).ok_or_else(|| "invalid hex digit".to_string())?;
        out.push(hi << 4 | lo);
    }
    Ok(out)
}

/// Constant-time byte comparison: no early exit on the first differing byte, so
/// the number of compared bytes does not depend on the match prefix.
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn iterated_hash_is_deterministic_and_length_stable() {
        let salt = [7u8; 16];
        let a = iterated_sha256(&salt, b"secret", AUTH_HASH_ITERATIONS);
        let b = iterated_sha256(&salt, b"secret", AUTH_HASH_ITERATIONS);
        assert_eq!(a, b);
        assert_eq!(a.len(), 32);
        // Different password → different hash.
        let c = iterated_sha256(&salt, b"secret2", AUTH_HASH_ITERATIONS);
        assert_ne!(a, c);
        // More iterations → different hash.
        let d = iterated_sha256(&salt, b"secret", AUTH_HASH_ITERATIONS + 1);
        assert_ne!(a, d);
    }

    #[test]
    fn constant_time_eq_detects_difference() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
    }

    #[test]
    fn hex_round_trips() {
        let bytes = [0x00, 0x01, 0x7f, 0x80, 0xff];
        let enc = hex_encode(&bytes);
        assert_eq!(enc, "00017f80ff");
        assert_eq!(hex_decode(&enc).unwrap(), bytes);
        assert_eq!(hex_decode("00017F80FF").unwrap(), bytes);
        assert!(hex_decode("00 01 7F 80 FF").is_err());
        assert!(hex_decode("abc").is_err());
        assert!(hex_decode("xyz").is_err());
        assert!(hex_decode("").is_err());
    }

    #[test]
    fn new_auth_entry_shape() {
        let entry = new_auth_entry("alice", "secret", AUTH_HASH_ITERATIONS);
        assert_eq!(entry["user"], "alice");
        assert_eq!(entry["iterations"], AUTH_HASH_ITERATIONS);
        assert!(entry["salt"].is_string());
        assert!(entry["hash"].is_string());
        // The hash verifies against the stored salt/iterations.
        let salt = hex_decode(entry["salt"].as_str().unwrap()).unwrap();
        let hash = hex_decode(entry["hash"].as_str().unwrap()).unwrap();
        let recompute = iterated_sha256(&salt, b"secret", AUTH_HASH_ITERATIONS);
        assert!(constant_time_eq(&recompute, &hash));
    }

    #[test]
    fn new_auth_entry_clamps_zero_iterations() {
        let entry = new_auth_entry("alice", "secret", 0);
        assert_eq!(entry["iterations"], 1);
        let salt = hex_decode(entry["salt"].as_str().unwrap()).unwrap();
        let hash = hex_decode(entry["hash"].as_str().unwrap()).unwrap();
        let recompute = iterated_sha256(&salt, b"secret", 1);
        assert!(constant_time_eq(&recompute, &hash));
    }
}
