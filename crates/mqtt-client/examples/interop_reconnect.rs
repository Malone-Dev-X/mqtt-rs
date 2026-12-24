//! Verify automatic reconnect and offline replay through a disposable loopback relay.

use mqtt_client::{Client, ClientConfig, ClientEvent, PublishResult};
use mqtt_proto::{ProtocolVersion, QoS};
use std::error::Error;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let port: u16 = std::env::args()
        .nth(1)
        .ok_or("missing broker port")?
        .parse()?;
    for version in [
        ProtocolVersion::V31,
        ProtocolVersion::V311,
        ProtocolVersion::V5,
    ] {
        tokio::time::timeout(Duration::from_secs(15), verify(port, version)).await??;
    }
    Ok(())
}

async fn verify(port: u16, version: ProtocolVersion) -> Result<(), Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let id = format!("r{version:?}-{}", std::process::id());
    let topic = format!("interop/{id}");
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let config = ClientConfig::new(uri, id)
        .protocol_version(version)
        .clean_start(false)
        .session_expiry_interval((version == ProtocolVersion::V5).then_some(60));
    let (client, mut events) = Client::connect(config).await?;
    let relay = || async {
        let (mut local, _) = listener.accept().await?;
        let mut remote = TcpStream::connect(("127.0.0.1", port)).await?;
        Ok::<_, std::io::Error>(tokio::spawn(async move {
            tokio::io::copy_bidirectional(&mut local, &mut remote).await
        }))
    };
    let first = relay().await?;
    assert!(matches!(events.recv().await, Some(ClientEvent::Connected)));
    client.subscribe(&topic, QoS::ExactlyOnce).await?;
    first.abort();
    let _ = first.await;
    assert!(matches!(
        events.recv().await,
        Some(ClientEvent::Disconnected { .. })
    ));
    // Hold the replacement connection until the original client queues a message.
    let result = client
        .publish(&topic, "queued", QoS::ExactlyOnce, false)
        .await?;
    assert_eq!(result, PublishResult::QueuedOffline);
    let second = relay().await?;
    assert!(matches!(events.recv().await, Some(ClientEvent::Connected)));
    let (mut published, mut delivered) = (false, false);
    while !published || !delivered {
        match events.recv().await {
            Some(ClientEvent::Published {
                packet_id: Some(_), ..
            }) if !published => published = true,
            Some(ClientEvent::Message(msg)) if !delivered => {
                assert_eq!(msg.topic.as_str(), topic);
                assert_eq!(msg.payload.as_ref(), b"queued");
                assert_eq!(msg.qos, QoS::ExactlyOnce);
                delivered = true;
            }
            event => return Err(format!("unexpected reconnect event {event:?}").into()),
        }
    }
    client.unsubscribe(&topic).await?;
    client.disconnect().await;
    second.abort();
    println!("PASS Rust {version:?} automatic reconnect and QoS 2 replay on {port}");
    Ok(())
}
