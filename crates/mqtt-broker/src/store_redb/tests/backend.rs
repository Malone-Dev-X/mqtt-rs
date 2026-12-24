use std::io;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

use redb::{BackendError, StorageBackend, backends::InMemoryBackend};

#[derive(Debug)]
pub(super) struct Faults {
    memory: InMemoryBackend,
    mode: AtomicU8,
}

impl Faults {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            memory: InMemoryBackend::new(),
            mode: AtomicU8::new(0),
        })
    }

    pub(super) fn read_failure(&self) {
        self.mode.store(1, Ordering::SeqCst);
    }
    pub(super) fn sync_failure(&self) {
        self.mode.store(2, Ordering::SeqCst);
    }
    pub(super) fn disk_full(&self) {
        self.mode.store(3, Ordering::SeqCst);
    }
    pub(super) fn recover(&self) {
        self.mode.store(0, Ordering::SeqCst);
    }
}

#[derive(Debug)]
pub(super) struct Backend(pub(super) Arc<Faults>);

impl StorageBackend for Backend {
    fn len(&self) -> Result<u64, BackendError> {
        self.0.memory.len()
    }
    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.0.memory.set_len(len)
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        if self.0.mode.load(Ordering::SeqCst) == 3 {
            return Err(io::Error::from(io::ErrorKind::StorageFull).into());
        }
        self.0.memory.write(offset, data)
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        if self.0.mode.load(Ordering::SeqCst) == 1 {
            return Err(io::Error::other("injected backend read failure").into());
        }
        self.0.memory.read(offset, out)
    }
    fn sync_data(&self) -> Result<(), BackendError> {
        if self.0.mode.load(Ordering::SeqCst) == 2 {
            return Err(io::Error::other("injected durable commit failure").into());
        }
        self.0.memory.sync_data()
    }
}
