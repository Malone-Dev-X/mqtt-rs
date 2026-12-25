//! Low-rate publishers should sleep between useful sends rather than busy-wake.

use std::future::Future;
use std::sync::{Arc, atomic::Ordering};
use std::task::Poll;
use std::time::Duration;

use super::super::{Counters, PublisherCfg, Xorshift, bench_publisher};
use crate::conn::{ClientConnection, ClientOptions};

fn connection(uri: String) -> Result<Arc<ClientConnection>, crate::error::CliError> {
    Ok(Arc::new(ClientConnection::resolve(
        Some(uri),
        None,
        &ClientOptions::default(),
    )?))
}

#[tokio::test]
async fn delayed_publisher_spreads_recovery_and_repays_the_budget()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = mqtt_broker::default_shared(mqtt_broker::BrokerConfig {
        allow_insecure_listener: true,
        ..mqtt_broker::BrokerConfig::default()
    })?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let broker = tokio::spawn(mqtt_broker::accept_loop(listener, shared.clone()));
    let counters = Arc::new(Counters::new());
    let mut publisher = std::pin::pin!(bench_publisher(PublisherCfg {
        connection: connection(uri)?,
        rate: 10,
        duration: 3,
        payload: vec![1],
        qos: mqtt_proto::QoS::AtMostOnce,
        counters: counters.clone(),
        quiet: true,
        generate: false,
        worker: 0,
        rng: Box::new(Xorshift(1)),
        conn_index: 0,
    }));
    let ready = tokio::time::timeout(
        Duration::from_secs(3),
        std::future::poll_fn(|cx| match publisher.as_mut().poll(cx) {
            Poll::Ready(result) => Poll::Ready(result.map(|()| false)),
            Poll::Pending if counters.publishers_ready.load(Ordering::Relaxed) == 1 => {
                Poll::Ready(Ok(true))
            }
            Poll::Pending => Poll::Pending,
        }),
    )
    .await??;
    assert!(ready, "publisher exited before CONNACK");
    tokio::time::sleep(Duration::from_millis(750)).await;
    let early = tokio::time::timeout(Duration::from_millis(120), publisher.as_mut()).await;
    let burst = counters.published.load(Ordering::Relaxed);
    assert!(early.is_err());
    tokio::time::timeout(Duration::from_secs(3), publisher).await??;
    shared.request_shutdown();
    tokio::time::timeout(Duration::from_secs(3), broker).await???;
    assert!(
        burst <= 3,
        "sent {burst} messages in the first 120 ms after resume"
    );
    assert!((28..=29).contains(&counters.published.load(Ordering::Relaxed)));
    Ok(())
}

#[tokio::test]
async fn low_rate_publisher_limits_wakeups_while_sustaining_traffic()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = mqtt_broker::default_shared(mqtt_broker::BrokerConfig {
        allow_insecure_listener: true,
        ..mqtt_broker::BrokerConfig::default()
    })?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let broker = tokio::spawn(mqtt_broker::accept_loop(listener, shared.clone()));
    let counters = Arc::new(Counters::new());
    let mut polls = 0;
    let result = {
        let mut publisher = std::pin::pin!(bench_publisher(PublisherCfg {
            connection: connection(uri)?,
            rate: 10,
            duration: 2,
            payload: vec![1],
            qos: mqtt_proto::QoS::AtMostOnce,
            counters: counters.clone(),
            quiet: true,
            generate: false,
            worker: 0,
            rng: Box::new(Xorshift(1)),
            conn_index: 0,
        }));
        tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| {
                polls += 1;
                publisher.as_mut().poll(cx)
            }),
        )
        .await
    };
    shared.request_shutdown();
    tokio::time::timeout(Duration::from_secs(3), broker).await???;
    result??;

    let published = counters.published.load(Ordering::Relaxed);
    assert!(
        (15..=20).contains(&published),
        "10 msg/s publisher sent {published} messages in two seconds"
    );
    assert!(
        polls <= 200,
        "low-rate publisher woke {polls} times for {published} sends"
    );
    Ok(())
}

#[tokio::test]
async fn delayed_low_rate_tick_cannot_extend_the_publisher_deadline()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = mqtt_broker::default_shared(mqtt_broker::BrokerConfig {
        allow_insecure_listener: true,
        ..mqtt_broker::BrokerConfig::default()
    })?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let broker = tokio::spawn(mqtt_broker::accept_loop(listener, shared.clone()));
    let counters = Arc::new(Counters::new());
    let (ready, finished) = {
        let mut publisher = std::pin::pin!(bench_publisher(PublisherCfg {
            connection: connection(uri)?,
            rate: 1,
            duration: 2,
            payload: vec![1],
            qos: mqtt_proto::QoS::AtMostOnce,
            counters: counters.clone(),
            quiet: true,
            generate: false,
            worker: 0,
            rng: Box::new(Xorshift(1)),
            conn_index: 0,
        }));
        let ready = tokio::time::timeout(
            Duration::from_secs(3),
            std::future::poll_fn(|cx| match publisher.as_mut().poll(cx) {
                Poll::Ready(result) => Poll::Ready(result.map(|()| false)),
                Poll::Pending if counters.publishers_ready.load(Ordering::Relaxed) == 1 => {
                    Poll::Ready(Ok(true))
                }
                Poll::Pending => Poll::Pending,
            }),
        )
        .await;
        let finished = if matches!(&ready, Ok(Ok(true))) {
            // Delay only this publisher, keeping the real broker and client driver live.
            tokio::time::sleep(Duration::from_millis(1700)).await;
            Some(tokio::time::timeout(Duration::from_millis(600), publisher.as_mut()).await)
        } else {
            None
        };
        (ready, finished)
    };
    shared.request_shutdown();
    tokio::time::timeout(Duration::from_secs(3), broker).await???;
    assert!(ready??, "publisher ended before becoming ready");
    let result = finished.ok_or("publisher never became ready")?;
    assert!(
        result.is_ok(),
        "missed tick extended the two-second publisher deadline"
    );
    result??;
    assert_eq!(counters.published.load(Ordering::Relaxed), 1);
    Ok(())
}
