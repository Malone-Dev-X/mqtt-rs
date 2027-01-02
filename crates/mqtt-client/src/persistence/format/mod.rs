//! Versioned binary envelope, record codec, and integrity helpers.

mod decode;
mod encode;
mod reader;

use std::collections::VecDeque;
use std::io;

use mqtt_proto::Message;
use mqtt_proto::packet::Publish;
use mqtt_session::StoredOutbound;
use sha2::{Digest, Sha256};

use super::StoredSubscription;
use crate::config::ClientConfig;

pub(super) const LEGACY_MAGIC: &[u8; 8] = b"MQTTCS02";
pub(super) const MAGIC: &[u8; 8] = b"MQTTCS03";
pub(super) const IDENTITY_LEN: usize = 32;
pub(super) const HEADER_LEN: usize = MAGIC.len() + IDENTITY_LEN + 8;
pub(super) const MAX_TOPIC_LEVELS: usize = 64;
pub(super) const MAX_SUBSCRIPTION_ID: u32 = 268_435_455;

pub(in crate::persistence) use decode::decode;
pub(in crate::persistence) use encode::encode;

pub(super) struct Decoded {
    pub(super) assigned_client_id: Option<String>,
    pub(super) offline: VecDeque<Message>,
    pub(super) subscriptions: Vec<StoredSubscription>,
    pub(super) outbound: Vec<StoredOutbound>,
    pub(super) inbound: Vec<Publish>,
}

pub(super) fn corrupt(path: &std::path::Path, reason: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("local persistence {} is corrupt: {reason}", path.display()),
    )
}

pub(super) fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

pub(super) fn identity_hash(cfg: &ClientConfig) -> [u8; IDENTITY_LEN] {
    let mut hasher = Sha256::new();
    let mut field = |label: &[u8], value: &[u8]| {
        hasher.update((label.len() as u64).to_le_bytes());
        hasher.update(label);
        hasher.update((value.len() as u64).to_le_bytes());
        hasher.update(value);
    };
    // Keep the identity schema tag stable across envelope revisions so stores from
    // earlier formats retain the same hash and migrate in place on open.
    field(b"schema", b"mqtt-client-local-v2");
    field(b"client_id", cfg.client_id.as_bytes());
    field(b"uri", cfg.uri.as_bytes());
    field(
        b"username",
        cfg.username.as_deref().unwrap_or("").as_bytes(),
    );
    field(b"version", format!("{:?}", cfg.protocol_version).as_bytes());
    hasher.finalize().into()
}
