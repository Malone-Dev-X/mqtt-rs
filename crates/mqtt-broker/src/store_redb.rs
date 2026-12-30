//! Transactional redb stores. Missing records and backend failures remain distinct.

use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use mqtt_codec::{properties_from_bytes, properties_to_bytes};
use mqtt_proto::{PacketId, Publish, QoS, TopicName};
use mqtt_session::StoredOutbound;
use redb::{ReadableDatabase, ReadableTable, TableHandle};

use crate::error::{BrokerError, BrokerStoreError};
use crate::store::{
    MessageStore, OfflineLimits, OfflineQueue, RetainedLimits, RetainedMessage, RetainedStore,
    SessionStore, StoreResult, StoredOffline, StoredSession,
};

mod lifecycle;
mod messages;
pub(crate) mod notifications;
mod offline;
mod outbound;
mod publication;
mod records;
mod recovery;
mod retained;
mod session;
mod value;
pub(crate) mod will_commit;
use records::*;
use value::RedbBytes;

type TableDef = redb::TableDefinition<'static, String, RedbBytes>;
const SESSIONS: TableDef = redb::TableDefinition::new("sessions");
const OUTBOUND: TableDef = redb::TableDefinition::new("outbound");
const INBOUND: TableDef = redb::TableDefinition::new("inbound");
const RETAINED: TableDef = redb::TableDefinition::new("retained");
const OFFLINE: TableDef = redb::TableDefinition::new("offline");
const OFFLINE_ENTRIES: TableDef = redb::TableDefinition::new("offline_entries");
const WILLS: TableDef = redb::TableDefinition::new("pending_wills");
const METADATA: TableDef = redb::TableDefinition::new("metadata");
const NOTIFICATIONS: TableDef = redb::TableDefinition::new("will_notifications");

/// Maximum expired entries or client queues handled in one expiry-sweep transaction.
const EXPIRY_PURGE_BATCH: usize = 64;

fn store_error(error: impl std::error::Error + Send + Sync + 'static) -> BrokerError {
    BrokerError::Store(BrokerStoreError::Backend(Box::new(error)))
}

fn corrupt() -> BrokerError {
    BrokerError::Store(BrokerStoreError::CorruptRecord)
}

fn key_client_pid(client_id: &str, packet_id: u16) -> String {
    format!("{}\0{}\0{}", client_id.len(), client_id, packet_id)
}

fn prefix_client(client_id: &str) -> String {
    format!("{}\0{}\0", client_id.len(), client_id)
}

fn remove_prefix(
    transaction: &redb::WriteTransaction,
    definition: TableDef,
    prefix: &str,
) -> StoreResult<usize> {
    let mut table = transaction.open_table(definition).map_err(store_error)?;
    let keys = table
        .range(prefix.to_owned()..)
        .map_err(store_error)?
        .map(|row| row.map(|(key, _)| key.value()).map_err(store_error))
        .take_while(|key| {
            key.as_ref().is_err() || key.as_ref().is_ok_and(|key| key.starts_with(prefix))
        })
        .collect::<StoreResult<Vec<_>>>()?;
    let removed = keys.len();
    for key in keys {
        table.remove(key).map_err(store_error)?;
    }
    Ok(removed)
}

/// Shared redb database handle with transactional table helpers.
#[derive(Clone)]
pub struct RedbStore {
    db: Arc<redb::Database>,
}

#[cfg(test)]
#[derive(Default)]
struct TestStoreState {
    commits: std::sync::atomic::AtomicUsize,
    fail_next_commit: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
fn test_store_state(db: &Arc<redb::Database>) -> Arc<TestStoreState> {
    use std::sync::{Mutex, OnceLock};
    static STATES: OnceLock<Mutex<std::collections::HashMap<usize, Arc<TestStoreState>>>> =
        OnceLock::new();
    let mut states = STATES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    states.entry(Arc::as_ptr(db) as usize).or_default().clone()
}
/// redb-backed session and durable Will store.
pub struct RedbSessionStore {
    store: RedbStore,
}
/// redb-backed outbound/inbound exchange and offline message store.
pub struct RedbMessageStore {
    store: RedbStore,
}
/// redb-backed retained message store.
pub struct RedbRetainedStore {
    store: RedbStore,
    limits: RetainedLimits,
}

impl RedbStore {
    /// Open or create a redb database file and initialize all store tables transactionally.
    pub fn open(path: &Path) -> StoreResult<Self> {
        let db = redb::Database::create(path).map_err(store_error)?;
        // Initialize all tables transactionally so a missing table is never mistaken for an empty store.
        let transaction = db.begin_write().map_err(store_error)?;
        for definition in [
            SESSIONS,
            OUTBOUND,
            INBOUND,
            RETAINED,
            OFFLINE,
            OFFLINE_ENTRIES,
            WILLS,
            METADATA,
            NOTIFICATIONS,
        ] {
            transaction.open_table(definition).map_err(store_error)?;
        }
        retained::initialize_usage(&transaction)?;
        transaction.commit().map_err(store_error)?;
        Ok(Self { db: Arc::new(db) })
    }

    /// Open a write transaction without the test commit accounting of [`Self::commit_write`].
    fn begin_write(&self) -> StoreResult<redb::WriteTransaction> {
        self.db.begin_write().map_err(store_error)
    }

    /// Commit a write transaction; test builds count successful commits per shared database.
    fn commit_write(&self, transaction: redb::WriteTransaction) -> StoreResult<()> {
        #[cfg(test)]
        let state = test_store_state(&self.db);
        #[cfg(test)]
        if state
            .fail_next_commit
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            drop(transaction);
            return Err(store_error(std::io::Error::other(
                "injected commit failure",
            )));
        }
        transaction.commit().map_err(store_error)?;
        #[cfg(test)]
        state
            .commits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    /// Successful write-transaction commits in test builds.
    #[cfg(test)]
    pub(crate) fn commit_count(&self) -> usize {
        test_store_state(&self.db)
            .commits
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Reset the test commit counter before measuring one operation.
    #[cfg(test)]
    pub(crate) fn reset_commit_count(&self) {
        test_store_state(&self.db)
            .commits
            .store(0, std::sync::atomic::Ordering::SeqCst);
    }

    /// Make the next test commit fail without writing.
    #[cfg(test)]
    pub(crate) fn fail_next_commit(&self) {
        test_store_state(&self.db)
            .fail_next_commit
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Wrap an already-open test database.
    #[cfg(test)]
    pub(crate) fn from_db(db: Arc<redb::Database>) -> Self {
        Self { db }
    }

    fn write(&self, definition: TableDef, key: String, value: Option<Vec<u8>>) -> StoreResult<()> {
        let transaction = self.begin_write()?;
        let offline_client = (definition.name() == OFFLINE.name()).then(|| key.clone());
        {
            let mut table = transaction.open_table(definition).map_err(store_error)?;
            match value {
                Some(value) => {
                    table.insert(key, value.as_slice()).map_err(store_error)?;
                }
                None => {
                    table.remove(key).map_err(store_error)?;
                }
            }
        }
        if definition.name() == RETAINED.name() {
            retained::invalidate_usage(&transaction)?;
        }
        if let Some(client_id) = offline_client {
            offline::remove_entries(&transaction, &client_id)?;
        }
        self.commit_write(transaction)
    }

    fn read_with<T>(
        &self,
        definition: TableDef,
        key: String,
        map: impl FnOnce(&[u8]) -> StoreResult<T>,
    ) -> StoreResult<Option<T>> {
        let transaction = self.db.begin_read().map_err(store_error)?;
        let table = transaction.open_table(definition).map_err(store_error)?;
        let value = table.get(key).map_err(store_error)?;
        value.map(|value| map(value.value())).transpose()
    }

    #[cfg(test)]
    fn read(&self, definition: TableDef, key: String) -> StoreResult<Option<Vec<u8>>> {
        self.read_with(definition, key, |value| Ok(value.to_vec()))
    }

    fn scan_with<T>(
        &self,
        definition: TableDef,
        prefix: Option<&str>,
        mut map: impl FnMut(String, &[u8]) -> StoreResult<T>,
    ) -> StoreResult<Vec<T>> {
        let transaction = self.db.begin_read().map_err(store_error)?;
        let table = transaction.open_table(definition).map_err(store_error)?;
        let entries = match prefix {
            Some(prefix) => table.range(prefix.to_owned()..).map_err(store_error)?,
            None => table.range(..).map_err(store_error)?,
        };
        let mut records = Vec::new();
        for entry in entries {
            let (key, value) = entry.map_err(store_error)?;
            let key = key.value();
            if prefix.is_some_and(|prefix| !key.starts_with(prefix)) {
                break;
            }
            records.push(map(key, value.value())?);
        }
        Ok(records)
    }

    #[cfg(test)]
    fn scan(
        &self,
        definition: TableDef,
        prefix: Option<&str>,
    ) -> StoreResult<Vec<(String, Vec<u8>)>> {
        self.scan_with(definition, prefix, |key, value| Ok((key, value.to_vec())))
    }
}

impl RedbStore {
    /// Snapshot up to `limit` front offline entries for batched replay.
    pub(crate) fn peek_offline_batch(
        &self,
        client_id: &str,
        limit: usize,
    ) -> StoreResult<Vec<StoredOffline>> {
        let transaction = self.db.begin_read().map_err(store_error)?;
        offline::next_batch(&transaction, client_id, limit)
    }

    /// Atomically remove consecutive offline entries and persist promoted outbound states.
    pub(crate) fn promote_offline_batch(
        &self,
        client_id: &str,
        promotions: &[(u64, Option<StoredOutbound>)],
    ) -> StoreResult<bool> {
        let promotions = promotions
            .iter()
            .map(|(sequence, state)| (*sequence, state.as_ref()))
            .collect::<Vec<_>>();
        let transaction = self.begin_write()?;
        let changed = offline::promote_batch(&transaction, client_id, &promotions)?;
        if changed {
            self.commit_write(transaction)?;
        }
        Ok(changed)
    }
}

/// Session, message, and retained stores sharing one redb database.
pub type RedbStoreSet = (
    Arc<dyn SessionStore>,
    Arc<dyn MessageStore>,
    Arc<dyn RetainedStore>,
);

/// Open one redb database and return all three store handles sharing it.
pub fn open_redb_stores(path: &Path) -> StoreResult<RedbStoreSet> {
    Ok(RedbStore::open(path)?.stores())
}

impl RedbStore {
    pub(crate) fn stores(&self) -> RedbStoreSet {
        self.stores_with_retained_limits(RetainedLimits::default())
    }

    pub(crate) fn stores_with_retained_limits(&self, limits: RetainedLimits) -> RedbStoreSet {
        (
            Arc::new(RedbSessionStore {
                store: self.clone(),
            }),
            Arc::new(RedbMessageStore {
                store: self.clone(),
            }),
            Arc::new(RedbRetainedStore {
                store: self.clone(),
                limits,
            }),
        )
    }
}

#[cfg(test)]
mod tests;
