//! Async timeout helper independent of the executor polling the Python coroutine.

use std::time::Duration;

use tokio::sync::oneshot;

pub(crate) async fn timeout<F: std::future::Future>(
    duration: Duration,
    future: F,
) -> Option<F::Output> {
    let (sender, receiver) = oneshot::channel();
    let handle = pyo3_async_runtimes::tokio::get_runtime().spawn(async move {
        tokio::time::sleep(duration).await;
        let _ = sender.send(());
    });
    let mut future = std::pin::pin!(future);
    let output = tokio::select! {
        biased;
        output = &mut future => Some(output),
        _ = receiver => None,
    };
    handle.abort();
    output
}
