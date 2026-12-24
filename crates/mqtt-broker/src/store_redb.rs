//! Transactional redb stores. Missing records and backend failures remain distinct.

use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use mqtt_codec::{properties_from_bytes, properties_to_bytes};
use mqtt_proto::{PacketId, Publish, QoS, TopicName};
use redb::{ReadableDatabase, ReadableTable};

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
mod records;
mod recovery;
mod retained;
mod session;
pub(crate) mod will_commit;
use records::*;

type TableDef = redb::TableDefinition<'static, String, Vec<u8>>;
const SESSIONS: TableDef = redb::TableDefinition::new("sessions");
const OUTBOUND: TableDef = redb::TableDefinition::new("outbound");
const INBOUND: TableDef = redb::TableDefinition::new("inbound");
const RETAINED: TableDef = redb::TableDefinition::new("retained");
const OFFLINE: TableDef = redb::TableDefinition::new("offline");
const WILLS: TableDef = redb::TableDefinition::new("pending_wills");
const METADATA: TableDef = redb::TableDefinition::new("metadata");
const NOTIFICATIONS: TableDef = redb::TableDefinition::new("will_notifications");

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

/// Shared redb database handle with transactional table helpers.
#[derive(Clone)]
pub struct RedbStore {
    db: Arc<redb::Database>,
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
            WILLS,
            METADATA,
            NOTIFICATIONS,
        ] {
            transaction.open_table(definition).map_err(store_error)?;
        }
        transaction.commit().map_err(store_error)?;
        Ok(Self { db: Arc::new(db) })
    }

    fn write(&self, definition: TableDef, key: String, value: Option<Vec<u8>>) -> StoreResult<()> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        {
            let mut table = transaction.open_table(definition).map_err(store_error)?;
            match value {
                Some(value) => {
                    table.insert(key, value).map_err(store_error)?;
                }
                None => {
                    table.remove(key).map_err(store_error)?;
                }
            }
        }
        transaction.commit().map_err(store_error)
    }

    fn read(&self, definition: TableDef, key: String) -> StoreResult<Option<Vec<u8>>> {
        let transaction = self.db.begin_read().map_err(store_error)?;
        let table = transaction.open_table(definition).map_err(store_error)?;
        Ok(table
            .get(key)
            .map_err(store_error)?
            .map(|value| value.value()))
    }

    fn scan(
        &self,
        definition: TableDef,
        prefix: Option<&str>,
    ) -> StoreResult<Vec<(String, Vec<u8>)>> {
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
            records.push((key, value.value()));
        }
        Ok(records)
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
