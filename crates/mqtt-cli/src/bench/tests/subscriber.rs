//! Exercise subscription recovery against a real broker after server-side closure.

use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;

use mqtt_client::{Client, ClientConfig};
use mqtt_proto::QoS;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::super::subscriber::real_divergence_ms;
use super::super::{Counters, bench_subscriber, drain_subscribers};
use crate::conn::{ClientConnection, ClientOptions};

fn connection(uri: &str) -> Result<Arc<ClientConnection>, Box<dyn std::error::Error>> {
    Ok(Arc::new(ClientConnection::resolve(
        Some(uri.to_string()),
        None,
        &ClientOptions::default(),
    )?))
}

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// The wall clock can lag the monotonic clock (NTP/WSL resync); the divergence diagnostic
/// must report that as a negative value instead of panicking on `Duration` subtraction.
#[test]
fn wall_clock_lag_is_reported_as_negative_divergence() {
    let start_real = std::time::SystemTime::now() - Duration::from_secs(1);
    let lagging = real_divergence_ms(start_real, Duration::from_secs(30));
    assert!(
        lagging < -20_000.0,
        "a lagging wall clock must yield a large negative divergence, got {lagging}"
    );
    let ahead = real_divergence_ms(start_real, Duration::from_millis(100));
    assert!(
        ahead > 0.0,
        "a wall clock ahead of monotonic must stay positive, got {ahead}"
    );
}

async fn until(predicate: impl Fn() -> bool) -> TestResult {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}

async fn short_packet(
    stream: &mut tokio::net::TcpStream,
) -> Result<(u8, Vec<u8>), Box<dyn std::error::Error>> {
    let header = stream.read_u8().await?;
    let length = stream.read_u8().await?;
    assert!(length < 128, "fixture expects a short CONNECT or SUBSCRIBE");
    let mut payload = vec![0; usize::from(length)];
    stream.read_exact(&mut payload).await?;
    Ok((header, payload))
}

async fn accept_subscription(
    listener: &tokio::net::TcpListener,
) -> Result<(tokio::net::TcpStream, Vec<u8>), Box<dyn std::error::Error>> {
    let (mut stream, _) = listener.accept().await?;
    assert_eq!(short_packet(&mut stream).await?.0, 0x10);
    stream.write_all(&[0x20, 2, 0, 0]).await?;
    let (header, payload) = short_packet(&mut stream).await?;
    assert_eq!(header, 0x82);
    Ok((stream, payload))
}

#[tokio::test]
async fn subscriber_deadline_bounds_a_missing_reconnect_suback() -> TestResult {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let counters = Arc::new(Counters::new());
    let mut subscribers = tokio::task::JoinSet::new();
    subscribers.spawn(bench_subscriber(
        connection(&format!("mqtt://{}", listener.local_addr()?))?,
        "suback-deadline".into(),
        QoS::AtMostOnce,
        counters.clone(),
        "bench/x".into(),
        true,
    ));
    let result = async {
        let (mut first, request) =
            tokio::time::timeout(Duration::from_secs(3), accept_subscription(&listener)).await??;
        first
            .write_all(&[0x90, 3, request[0], request[1], 0])
            .await?;
        until(|| counters.subscribers_ready.load(Ordering::Relaxed) == 1).await?;
        drop(first);

        // Keep the new socket alive but withhold its matching SUBACK.
        let (_second, _) =
            tokio::time::timeout(Duration::from_secs(3), accept_subscription(&listener)).await??;
        tokio::time::timeout(Duration::from_secs(3), drain_subscribers(&mut subscribers))
            .await
            .map_err(|_| "reconnect SUBACK wait exceeded the drain deadline")??;
        assert!(subscribers.is_empty());
        Ok(())
    }
    .await;
    subscribers.shutdown().await;
    result
}

#[tokio::test]
async fn subscriber_restores_subscription_after_server_disconnect() -> TestResult {
    let shared = mqtt_broker::default_shared(mqtt_broker::BrokerConfig {
        allow_insecure_listener: true,
        ..mqtt_broker::BrokerConfig::default()
    })?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let broker = tokio::spawn(mqtt_broker::accept_loop(listener, shared.clone()));
    let counters = Arc::new(Counters::new());
    let subscriber = tokio::spawn(bench_subscriber(
        connection(&uri)?,
        "reconnecting-subscriber".into(),
        QoS::AtMostOnce,
        counters.clone(),
        "bench/x".into(),
        true,
    ));
    let result = async {
        until(|| counters.subscribers_ready.load(Ordering::Relaxed) == 1).await?;
        let (publisher, mut events) =
            Client::connect(ClientConfig::new(uri, "reconnect-producer")).await?;
        crate::conn::wait_connected(&mut events, 3).await?;
        publisher
            .publish("bench/x", b"before".to_vec(), QoS::AtMostOnce, false)
            .await?;
        until(|| counters.delivered.load(Ordering::Relaxed) == 1).await?;

        let original = shared
            .registry
            .get("reconnecting-subscriber")
            .ok_or("subscriber missing from registry")?;
        original.disconnect(0x9f);
        until(|| {
            shared
                .registry
                .get("reconnecting-subscriber")
                .is_some_and(|next| !next.cmd_tx.same_channel(&original.cmd_tx))
        })
        .await?;

        let delivered = tokio::time::timeout(Duration::from_secs(3), async {
            while counters.delivered.load(Ordering::Relaxed) == 1 {
                publisher
                    .publish("bench/x", b"after".to_vec(), QoS::AtMostOnce, false)
                    .await?;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, mqtt_client::ClientError>(())
        })
        .await;
        publisher.disconnect().await;
        delivered.map_err(
            |_| "publications continued after reconnect but subscriber delivery never resumed",
        )??;
        assert_eq!(counters.subscribers_ready.load(Ordering::Relaxed), 1);
        Ok(())
    }
    .await;

    subscriber.abort();
    let _ = subscriber.await;
    shared.request_shutdown();
    tokio::time::timeout(Duration::from_secs(3), broker).await???;
    result
}
