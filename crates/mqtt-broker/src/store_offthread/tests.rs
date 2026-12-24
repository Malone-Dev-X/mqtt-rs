//! A blocking store operation runs off the async worker, so concurrent lightweight async
//! work is not starved for the whole blocking duration.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use super::OffThread;
use crate::store::StoreResult;

#[tokio::test]
async fn blocking_off_thread_op_does_not_starve_the_worker() {
    let off = OffThread::bounded(2);
    let blocker = tokio::task::spawn(async move {
        off.run(|| -> StoreResult<()> {
            // Simulate a redb commit/fsync: one blocking store transaction.
            std::thread::sleep(Duration::from_millis(400));
            Ok(())
        })
        .await
    });
    let start = std::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let tick = start.elapsed();
    blocker.await.unwrap().unwrap();
    assert!(
        tick < Duration::from_millis(300),
        "the 50ms async tick took {tick:?}: the async worker was starved by the blocking store op"
    );
}
