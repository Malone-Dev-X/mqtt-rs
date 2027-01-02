//! Exclusive store ownership, file loading, and atomic persistence writes.

use std::collections::{HashSet, VecDeque};
use std::fs::{self, OpenOptions, TryLockError};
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

/// Normalize equivalent paths, preferring the canonical file or parent directory.
fn normalized_key(path: &Path) -> io::Result<PathBuf> {
    if let Ok(canonical) = fs::canonicalize(path) {
        return Ok(canonical);
    }
    let absolute = absolute_key(path)?;
    let parent = absolute.parent().unwrap_or_else(|| Path::new("."));
    let Some(file_name) = absolute.file_name() else {
        return Ok(absolute);
    };
    Ok(fs::canonicalize(parent)
        .map(|canonical| canonical.join(file_name))
        .unwrap_or(absolute))
}

fn lock_path(key: &Path) -> PathBuf {
    let mut value = key.as_os_str().to_os_string();
    value.push(".lock");
    PathBuf::from(value)
}

fn create_parent(path: &Path) -> io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    Ok(())
}

fn acquire_lock(key: &Path, display: &Path) -> io::Result<fs::File> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path(key))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("local persistence {} is already in use", display.display()),
        )),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

/// Remove temp files left by a crash while the exclusive lock was held.
fn cleanup_stale_temps(path: &Path) {
    let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
        return;
    };
    let prefix = format!("{file_name}.tmp-");
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(&prefix))
        {
            let _ = fs::remove_file(entry.path());
        }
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
                lock_file: None,
                identity,
                assigned_client_id: None,
                offline: VecDeque::new(),
                subscriptions: Vec::new(),
                outbound: Vec::new(),
                inbound: Vec::new(),
            });
        };
        let key = normalized_key(&path)?;
        create_parent(&key)?;
        let key = normalized_key(&key)?;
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
        let lock_file = match acquire_lock(&key, &path) {
            Ok(lock_file) => lock_file,
            Err(error) => {
                release_key(&key);
                return Err(error);
            }
        };
        cleanup_stale_temps(&key);
        let opened = Self::load_locked(key.clone(), key.clone(), identity, lock_file);
        if opened.is_err() {
            release_key(&key);
        }
        opened
    }

    fn load_locked(
        path: PathBuf,
        key: PathBuf,
        identity: [u8; IDENTITY_LEN],
        lock_file: fs::File,
    ) -> io::Result<Self> {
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
                    lock_file: Some(lock_file),
                    identity,
                    assigned_client_id: decoded.assigned_client_id,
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
                lock_file: Some(lock_file),
                identity,
                assigned_client_id: None,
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
        normalized_key(path).is_ok_and(|key| {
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
            self.assigned_client_id.as_deref(),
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
            #[cfg(test)]
            test_abort_point(TestAbortPoint::BeforeSync);
            file.sync_all()?;
            Ok(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }
        #[cfg(test)]
        test_abort_point(TestAbortPoint::BeforeRename);
        if let Err(error) = fs::rename(&temp, path) {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }
        #[cfg(test)]
        test_abort_point(TestAbortPoint::AfterRename);
        Ok(())
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
#[repr(u8)]
pub(crate) enum TestAbortPoint {
    None = 0,
    BeforeSync = 1,
    BeforeRename = 2,
    AfterRename = 3,
}

#[cfg(test)]
static TEST_ABORT_POINT: std::sync::atomic::AtomicU8 =
    std::sync::atomic::AtomicU8::new(TestAbortPoint::None as u8);

#[cfg(test)]
pub(crate) fn set_test_abort_point(point: Option<TestAbortPoint>) {
    TEST_ABORT_POINT.store(
        point.map_or(TestAbortPoint::None as u8, |point| point as u8),
        Ordering::Relaxed,
    );
}

#[cfg(test)]
fn test_abort_point(point: TestAbortPoint) {
    if TEST_ABORT_POINT.load(Ordering::Relaxed) == point as u8 {
        std::process::abort();
    }
}

impl Drop for Persistence {
    fn drop(&mut self) {
        if let Some(file) = self.lock_file.take() {
            let _ = file.unlock();
            drop(file);
        }
        if let Some(key) = &self.lock_key {
            release_key(key);
        }
    }
}
