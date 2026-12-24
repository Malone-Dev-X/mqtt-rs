//! One-shot publish helpers create, connect, and disconnect a temporary Client.

use pyo3::prelude::*;
use pyo3::types::PyModule;

type Publication = (String, Vec<u8>, u8, bool);

/// Publish one message and wait for connection and its QoS completion within `connect_timeout` (default 10s).
#[pyfunction]
#[expect(
    clippy::too_many_arguments,
    reason = "Preserve the public Python helper's positional parameters"
)]
#[pyo3(signature = (topic, payload, qos = 0, retain = false, broker = "mqtt://127.0.0.1:1883", connect_timeout = None, *, language = "en"))]
pub fn single(
    py: Python,
    topic: String,
    payload: Vec<u8>,
    qos: u8,
    retain: bool,
    broker: &str,
    connect_timeout: Option<u64>,
    language: &str,
) -> PyResult<()> {
    run(
        py,
        vec![(topic, payload, qos, retain)],
        broker,
        connect_timeout,
        language,
    )
}

/// Publish multiple messages in order using one temporary client and wait within `connect_timeout` (default 10s).
#[pyfunction]
#[pyo3(signature = (messages, broker = "mqtt://127.0.0.1:1883", connect_timeout = None, *, language = "en"))]
pub fn multiple(
    py: Python,
    messages: Vec<(String, Vec<u8>, u8, bool)>,
    broker: &str,
    connect_timeout: Option<u64>,
    language: &str,
) -> PyResult<()> {
    run(py, messages, broker, connect_timeout, language)
}

fn run(
    py: Python,
    messages: Vec<Publication>,
    broker: &str,
    timeout: Option<u64>,
    language: &str,
) -> PyResult<()> {
    use mqtt_client::{Client, ClientConfig, ClientEvent};
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let localizer = crate::localization::select(language)?;
    let mut config = ClientConfig::new(
        broker,
        format!(
            "mqtt-rs-helper-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ),
    );
    config.protocol_version = mqtt_proto::ProtocolVersion::V311;
    let deadline = std::time::Duration::from_secs(timeout.unwrap_or(10));
    let diagnostics = localizer.clone();
    let result = py.detach(move || -> Result<(), crate::callback::AnyError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            let (client, mut events) = Client::connect(config).await?;
            let result = tokio::time::timeout(deadline, async {
                loop {
                    match events.recv().await {
                        Some(ClientEvent::Connected) => break,
                        Some(ClientEvent::ConnectFailed(failure)) => {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::ConnectionRefused,
                                failure.detail,
                            )
                            .into());
                        }
                        Some(ClientEvent::Disconnected { .. }) | None => {
                            return Err(mqtt_client::ClientError::NotConnected.into());
                        }
                        _ => {}
                    }
                }
                for (topic, payload, qos, retain) in messages {
                    let qos = crate::callback::parse_qos(qos)?;
                    client.publish(topic, payload, qos, retain).await?;
                    loop {
                        match events.recv().await {
                            Some(ClientEvent::Published { .. }) => break,
                            Some(ClientEvent::PublishRejected {
                                reason,
                                reason_string,
                                ..
                            }) => {
                                return Err(std::io::Error::new(
                                    std::io::ErrorKind::PermissionDenied,
                                    crate::diagnostics::publish_rejected(
                                        &diagnostics,
                                        reason,
                                        reason_string.as_deref(),
                                    ),
                                )
                                .into());
                            }
                            Some(ClientEvent::Disconnected { .. }) | None => {
                                return Err(mqtt_client::ClientError::NotConnected.into());
                            }
                            _ => {}
                        }
                    }
                }
                Ok::<(), crate::callback::AnyError>(())
            })
            .await;
            client.disconnect().await;
            result.map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    diagnostics.text("py-publish-timeout"),
                )
            })?
        })
    });
    result.map_err(|error| crate::callback::to_runtime_err(&localizer, error))
}

/// Register helpers in the `publish` submodule.
pub fn register_publish_helpers(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let publish = PyModule::new(m.py(), "publish")?;
    publish.add_function(pyo3::wrap_pyfunction!(
        crate::publish_helper::single,
        &publish
    )?)?;
    publish.add_function(pyo3::wrap_pyfunction!(
        crate::publish_helper::multiple,
        &publish
    )?)?;
    m.add("publish", &publish)?;
    Ok(())
}
