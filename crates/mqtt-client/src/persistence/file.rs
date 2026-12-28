//! Exclusive store ownership, file loading, and atomic persistence writes.

use std::collections::{HashSet, VecDeque};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

use super::Persistence;
use super::format::{IDENTITY_LEN, corrupt, decode, encode, fnv1a, identity_hash};
use crate::config::ClientConfig;

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);
static ACTIVE_STORES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

fn active_stores() -> &'static Mutex<HashSet<PathBuf>> {
    ACTIVE_STORES.get_or_init(|| Mutex::new(HashSet::new()))
}

fn absolute_key(path: &Path) -> io::Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

fn release_key(key: &PathBuf) {
    active_stores()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .remove(key);
}

impl Persistence {
    /// Create a disabled store that never touches the filesystem.
    #[cfg(test)]
    pub(crate) fn disabled() -> Self {
        Self::default()
    }

    /// Open the store, enforcing exclusive ownership and configurations identity.
    ///
    /// A missing file starts empty and is created; an existing corrupt file or a store
    /// belonging to another client configuration is rejected without modifying it.
    pub(crate) fn open(path: Option<PathBuf>, cfg: &ClientConfig) -> io::Result<Self> {
        let identity = identity_hash(cfg);
        let Some(path) = path else {
            return Ok(Self {
                path: None,
                lock_key: None,
                identity,
                offline: VecDeque::new(),
                subscriptions: Vec::new(),
                outbound: Vec::new(),
                inbound: Vec::new(),
            });
        };
        let key = absolute_key(&path)?;
        let inserted = active_stores()
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(key.clone());
        if !inserted {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                format!("local persistence {} is already in use", path.display()),
            ));
        }
        let opened = Self::load_locked(path, key.clone(), identity);
        if opened.is_err() {
            release_key(&key);
        }
        opened
    }

    fn load_locked(path: PathBuf, key: PathBuf, identity: [u8; IDENTITY_LEN]) -> io::Result<Self> {
        let bytes = match fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let store = if let Some(bytes) = bytes {
            match decode(&bytes, &identity) {
                Ok(decoded) => Self {
                    path: Some(path),
                    lock_key: Some(key),
                    identity,
                    offline: decoded.offline,
                    subscriptions: decoded.subscriptions,
                    outbound: decoded.outbound,
                    inbound: decoded.inbound,
                },
                Err(reason) => return Err(corrupt(&path, &reason)),
            }
        } else {
            Self {
                path: Some(path.clone()),
                lock_key: Some(key),
                identity,
                offline: VecDeque::new(),
                subscriptions: Vec::new(),
                outbound: Vec::new(),
                inbound: Vec::new(),
            }
        };
        store.save()?;
        Ok(store)
    }

    /// Whether a backing path is configured.
    #[cfg(test)]
    pub(crate) fn is_enabled(&self) -> bool {
        self.path.is_some()
    }

    /// Drop releases the in-process exclusive store key.
    #[cfg(test)]
    pub(crate) fn is_busy(path: &Path) -> bool {
        absolute_key(path).is_ok_and(|key| {
            active_stores()
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .contains(&key)
        })
    }

    pub(super) fn save(&self) -> io::Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let payload = encode(
            &self.subscriptions,
            &self.offline,
            &self.outbound,
            &self.inbound,
        )?;
        let mut data = Vec::with_capacity(super::format::HEADER_LEN + payload.len());
        data.extend_from_slice(super::format::MAGIC);
        data.extend_from_slice(&self.identity);
        data.extend_from_slice(&fnv1a(&payload).to_le_bytes());
        data.extend_from_slice(&payload);

        let mut temp = path.as_os_str().to_os_string();
        temp.push(format!(
            ".tmp-{}-{}",
            std::process::id(),
            TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        let temp = PathBuf::from(temp);
        let write_result = (|| -> io::Result<()> {
            let mut file = fs::File::create(&temp)?;
            file.write_all(&data)?;
            file.sync_all()?;
            Ok(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }
        if let Err(error) = fs::rename(&temp, path) {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }
        Ok(())
    }
}

impl Drop for Persistence {
    fn drop(&mut self) {
        if let Some(key) = &self.lock_key {
            release_key(key);
        }
    }
}
