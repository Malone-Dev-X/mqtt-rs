//! Basic connect / subscribe / publish / receive (`mqtt-client` minimal API).
//!
//! Prerequisite: a local broker at `mqtt://127.0.0.1:1883`.
//! (`cargo run -p rs-mqtt-cli -- broker --listen mqtt://127.0.0.1:1883`).
//!
//! Usage: `cargo run -p rs-mqtt-client --example basic_pubsub [broker-uri]`
//!
//! Consume the `EventReceiver` returned by `Client::connect` (no library callbacks;
//! callbacks belong to the Python boundary, mqtt-py). See `event_pump` for consumption patterns.

use mqtt_client::{Client, ClientConfig, ClientEvent, EventReceiver};
use mqtt_proto::{ProtocolVersion, QoS};

/// Wait for the first delivered message, skipping connection/acknowledgment events.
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

    let config = ClientConfig::new(&uri, "basic-pubsub").protocol_version(ProtocolVersion::V5);
    let (client, mut events) = Client::connect(config).await?;

    client.subscribe("demo/+", QoS::AtLeastOnce).await?;
    let result = client
        .publish("demo/temp", "22.5", QoS::AtLeastOnce, false)
        .await?;
    println!("publish -> {result:?}");

    match next_message(&mut events).await {
        Some(m) => println!(
            "received: topic={} qos={} retain={} payload={:?}",
            m.topic,
            m.qos.bits(),
            m.retain,
            String::from_utf8_lossy(&m.payload)
        ),
        None => eprintln!("event stream closed: no message received (broker 未运行？)"),
    }

    client.disconnect().await;
    Ok(())
}
