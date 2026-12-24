//! Dedicated store-thread mechanism (a): round-trip, FIFO order, and stopped-thread error.
//!
//! Compiled only under `--features redb-store` (the module itself is feature-gated). Each test
//! opens a fresh redb store on a unique temp file, so parallel tests never collide.
#![allow(clippy::unwrap_used)]

use super::*;

/// Open a fresh redb store on a unique temp file; returns the store and its path.
fn open_store() -> (RedbStore, std::path::PathBuf) {
    let pid = std::process::id();
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("mqtt-store-thread-{pid}-{unique}.redb"));
    let store = RedbStore::open(&path).unwrap();
    (store, path)
}

/// T1/T2: two ordered requests complete in submission order; generations strictly increase.
#[tokio::test]
async fn allocate_is_round_tripped_in_fifo_order() {
    let (store, path) = open_store();
    let thread = StoreThread::start(store).unwrap();
    let first = thread.allocate_generation().await.unwrap();
    let second = thread.allocate_generation().await.unwrap();
    assert!(
        second > first,
        "a FIFO single-writer thread must preserve request order"
    );
    thread.shutdown();
    drop(thread);
    let _ = std::fs::remove_file(path);
}

/// T3: submitting to a stopped thread yields a `BrokerStoreError`, never a silent drop.
#[tokio::test]
async fn stopped_thread_yields_a_store_error() {
    let (store, path) = open_store();
    let thread = StoreThread::start(store).unwrap();
    assert!(
        thread.allocate_generation().await.is_ok(),
        "allocation works while the thread is alive"
    );
    thread.shutdown();
    // A barrier queued after `Shutdown` is never executed: the thread exits first and drops
    // the queued request, so its reply is cancelled deterministically (no sleep needed).
    assert!(
        matches!(
            thread.drain().await,
            Err(BrokerError::Store(BrokerStoreError::Opaque(_)))
        ),
        "the thread must have stopped after the queued Shutdown"
    );
    let result = thread.allocate_generation().await;
    assert!(
        matches!(result, Err(BrokerError::Store(BrokerStoreError::Opaque(_)))),
        "a stopped thread must surface a BrokerStoreError, got {result:?}",
    );
    drop(thread);
    let _ = std::fs::remove_file(path);
}
