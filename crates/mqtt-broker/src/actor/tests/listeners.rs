use super::*;
use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::Connack;
use tokio::time::timeout;
use tokio_util::codec::Framed;

use crate::error::BrokerError;

#[tokio::test]
async fn active_limit_allows_authorized_takeover_without_admitting_another_client()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        max_clients: 1,
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(accept_loop(listener, shared.clone()));
    let mut peers = Vec::new();
    for id in ["owner", "owner", "overflow"] {
        let mut peer = Framed::new(
            tokio::net::TcpStream::connect(addr).await?,
            mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
        );
        peer.send(Packet::Connect(Connect::new(ProtocolVersion::V5, id)))
            .await?;
        let expected = if id == "overflow" {
            ReasonCode::ServerUnavailable
        } else {
            ReasonCode::Success
        };
        assert!(
            matches!(timeout(Duration::from_secs(1), peer.next()).await?, Some(Ok(Packet::Connack(Connack { reason, .. }))) if reason == expected)
        );
        peers.push(peer);
    }
    shared.request_shutdown();
    timeout(Duration::from_secs(1), task).await???;
    Ok(())
}

#[tokio::test]
async fn shutdown_finishes_listener_and_all_connected_and_preconnect_tasks()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(accept_loop(listener, shared.clone()));
    let _preconnect = tokio::net::TcpStream::connect(addr).await?;
    let mut peer = Framed::new(
        tokio::net::TcpStream::connect(addr).await?,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V311),
    );
    peer.send(Packet::Connect(Connect::new(
        ProtocolVersion::V311,
        "shutdown",
    )))
    .await?;
    assert!(matches!(peer.next().await, Some(Ok(Packet::Connack(_)))));
    shared.request_shutdown();
    timeout(Duration::from_secs(1), task).await???;
    assert!(shared.registry.is_empty());
    assert!(
        timeout(Duration::from_secs(1), peer.next())
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn stalled_websocket_handshake_does_not_block_a_valid_mqtt_connection()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        connect_timeout: Duration::from_millis(100),
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })?;
    let listener = mqtt_transport::listen(
        &mqtt_transport::MqttUri::parse("ws://127.0.0.1:0/mqtt")?,
        &mqtt_transport::ListenerConfig::default(),
    )
    .await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(accept_loop_tls(listener, shared));
    let _stalled = tokio::net::TcpStream::connect(addr).await?;
    tokio::task::yield_now().await;
    let result = timeout(Duration::from_millis(500), async {
        let stream = mqtt_transport::connect(
            &mqtt_transport::MqttUri::parse(&format!("ws://{addr}/mqtt"))?,
            &mqtt_transport::TransportConfig::default(),
        )
        .await?;
        let mut peer = Framed::new(
            stream,
            mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V311),
        );
        peer.send(Packet::Connect(Connect::new(ProtocolVersion::V311, "fast")))
            .await?;
        assert!(matches!(peer.next().await, Some(Ok(Packet::Connack(_)))));
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await;
    task.abort();
    let _ = task.await;
    result??;
    Ok(())
}

/// `accept_loop` refuses a non-production-safe configuration unless opted out.
#[tokio::test]
async fn accept_loop_rejects_non_production_safe_config() -> Result<(), Box<dyn std::error::Error>>
{
    // Default config is not production-safe and allow_insecure_listener defaults to false.
    let shared = default_shared(BrokerConfig::default())?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let error = accept_loop(listener, shared).await.unwrap_err();
    assert!(matches!(error, BrokerError::UnsafeListener));
    Ok(())
}

/// An explicit `allow_insecure_listener` opt-out lets a non-safe config run the accept loop.
#[tokio::test]
async fn accept_loop_allows_explicit_insecure_opt_out() -> Result<(), Box<dyn std::error::Error>> {
    let config = BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    };
    let shared = default_shared(config)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let task = tokio::spawn(accept_loop(listener, shared.clone()));
    shared.request_shutdown();
    let end = timeout(Duration::from_secs(2), task).await??;
    // Opt-out worked: the loop ran to shutdown (Ok), it was not rejected by the guard.
    assert!(end.is_ok());
    Ok(())
}
