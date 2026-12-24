//! Minimal MQTT 3.1 (legacy `MQIsdp`/3) connect/subscribe/publish/receive example.
//!
//! Prerequisite: a local broker at `mqtt://127.0.0.1:1883`.
//! (`cargo run -p rs-mqtt-cli -- broker --listen mqtt://0.0.0.0:1883`).
//!
//! Usage: `cargo run -p rs-mqtt-client --example mqtt31 [broker-uri]`
//!
//! Version selection (`ClientConfig::protocol_version`): `ProtocolVersion::V31` = legacy 3.1;
//! Python alias: `set_protocol_version("3")` (level number, `props.rs`).

use mqtt_client::{Client, ClientConfig, ClientEvent, EventReceiver};
use mqtt_proto::{ProtocolVersion, QoS};

async fn next_message(events: &mut EventReceiver) -> Option<mqtt_proto::Message> {
    while let Some(evt) = events.recv().await {
        if let ClientEvent::Message(m) = evt {
            return Some(m);
        }
    }
    None
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let uri = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "mqtt://127.0.0.1:1883".to_string());

    // legacy MQTT 3.1 ("MQIsdp"/3).
    let config = ClientConfig::new(&uri, "mqtt31-example").protocol_version(ProtocolVersion::V31);
    let (client, mut events) = Client::connect(config).await?;

    client.subscribe("demo/mqtt31", QoS::AtLeastOnce).await?;
    let result = client
        .publish("demo/mqtt31", "hello-v3.1", QoS::AtLeastOnce, false)
        .await?;
    println!("publish -> {result:?}");

    match next_message(&mut events).await {
        Some(m) => println!(
            "received: topic={} payload={}",
            m.topic,
            String::from_utf8_lossy(&m.payload)
        ),
        None => eprintln!("event stream closed: no message received (broker 未运行？)"),
    }

    client.disconnect().await;
    Ok(())
}
