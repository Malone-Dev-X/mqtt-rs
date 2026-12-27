//! Event pump: the recommended `mqtt-client` consumer pattern, an alternative to callbacks.
//!
//! Prerequisite: a local broker at `mqtt://127.0.0.1:1883`.
//!
//! Usage: `cargo run -p rs-mqtt-client --example event_pump [broker-uri]`
//!
//! Design (no library callback API):
//! - Consume `EventReceiver`; `timeout_at` composes event receipt with cancellation/timeouts
//!   into one awaitable operation, unlike closure callbacks;
//! - The handler is an **ordinary async function** with normal `&mut` state and other I/O awaits,
//!   without `Send + 'static` captures or reentrancy semantics;
//! - `ClientEvent::Disconnected` exposes disconnects (the engine reconnects while the pump continues).

use mqtt_client::{Client, ClientConfig, ClientEvent, EventReceiver, PublishResult};
use mqtt_proto::{ProtocolVersion, QoS};
use std::time::Duration;

/// Pump events until `max_messages` are processed or `timeout` expires.
///
/// Return the number of messages processed.
async fn pump(events: &mut EventReceiver, max_messages: u32, timeout: Duration) -> u32 {
    let mut handled = 0u32;
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        // Receive one event under the overall `deadline` (timeout stops the pump).
        let maybe_evt = tokio::time::timeout_at(deadline, events.recv()).await;
        let maybe_evt = match maybe_evt {
            Ok(evt) => evt,
            Err(_) => {
                eprintln!("pump timeout after {handled} messages");
                return handled;
            }
        };
        let Some(evt) = maybe_evt else {
            eprintln!("event stream closed (engine stopped)");
            return handled;
        };
        match evt {
            ClientEvent::Connected => println!("[pump] connected"),
            ClientEvent::ConnectFailed(failure) => {
                println!("[pump] connect failed: {}", failure.detail)
            }
            ClientEvent::Disconnected { reason } => println!("[pump] disconnected ({reason:?})"),
            ClientEvent::Published { packet_id, message } => {
                println!("[pump] published {} packet_id={packet_id:?}", message.topic)
            }
            ClientEvent::PublishRejected {
                packet_id,
                reason,
                reason_string,
            } => println!(
                "[pump] publish rejected packet_id={packet_id} reason={reason:?} reason_string={reason_string:?}"
            ),
            ClientEvent::Message(m) => {
                handled += 1;
                println!(
                    "[pump] msg #{handled}: {} qos={} payload={:?}",
                    m.topic,
                    m.qos.bits(),
                    String::from_utf8_lossy(&m.payload)
                );
                if handled >= max_messages {
                    return handled;
                }
            }
            _ => println!("[pump] unknown event"),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let uri = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "mqtt://127.0.0.1:1883".to_string());

    let config = ClientConfig::new(&uri, "event-pump").protocol_version(ProtocolVersion::V5);
    let (client, mut events) = Client::connect(config).await?;

    client.subscribe("pump/+", QoS::AtLeastOnce).await?;
    let result: PublishResult = client
        .publish("pump/one", "first", QoS::AtLeastOnce, false)
        .await?;
    println!("publish -> {result:?}");

    let handled = pump(&mut events, 3, Duration::from_secs(10)).await;
    println!("pump done: {handled} message(s)");

    client.disconnect().await;
    Ok(())
}
