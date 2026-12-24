use super::peer::{METHOD, TestBroker};
use bytes::Bytes;
use mqtt_client::{
    AuthSession, Client, ClientConfig, ClientError, ClientEvent, EnhancedAuth, EventReceiver,
};
use mqtt_proto::{ProtocolVersion, QoS};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

struct ClientExchange {
    round: usize,
}

impl AuthSession for ClientExchange {
    fn initial_data(&mut self) -> Result<Bytes, ClientError> {
        Ok(Bytes::from_static(b"initial"))
    }

    fn respond(&mut self, challenge: &[u8]) -> Result<Bytes, ClientError> {
        let data = match (self.round, challenge) {
            (0, b"challenge-1") => b"response-1",
            (1, b"challenge-2") => b"response-2",
            _ => return Err(ClientError::ProtocolViolation),
        };
        self.round += 1;
        Ok(Bytes::from_static(data))
    }

    fn finish(&mut self, data: &[u8]) -> Result<(), ClientError> {
        if self.round == 2 && data == b"server-proof" {
            Ok(())
        } else {
            Err(ClientError::ProtocolViolation)
        }
    }
}

async fn start(broker: &TestBroker, id: &str, count: Arc<AtomicUsize>) -> (Client, EventReceiver) {
    Client::connect(
        ClientConfig::new(format!("mqtt://{}", broker.addr), id)
            .protocol_version(ProtocolVersion::V5)
            .enhanced_auth(EnhancedAuth::new(METHOD, move || {
                count.fetch_add(1, Ordering::SeqCst);
                Box::new(ClientExchange { round: 0 })
            })),
    )
    .await
    .unwrap()
}

async fn connected(events: &mut EventReceiver) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(event) = events.recv().await {
            if matches!(event, ClientEvent::Connected) {
                return;
            }
        }
        panic!("client stopped before Connected");
    })
    .await
    .unwrap();
}

async fn delivered(events: &mut EventReceiver, expected: &[u8]) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(event) = events.recv().await {
            if let ClientEvent::Message(message) = event {
                assert_eq!(message.payload.as_ref(), expected);
                return;
            }
        }
        panic!("client stopped before message");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rust_client_and_broker_exchange_data_and_reconnect_with_fresh_state() {
    let broker = TestBroker::start(Duration::from_secs(3)).await;
    let count = Arc::new(AtomicUsize::new(0));
    let (client, mut events) = start(&broker, "end-to-end", count.clone()).await;
    connected(&mut events).await;
    client
        .subscribe("enhanced/data", QoS::AtLeastOnce)
        .await
        .unwrap();
    client
        .publish("enhanced/data", b"first", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    delivered(&mut events, b"first").await;
    broker
        .shared
        .registry
        .get("end-to-end")
        .unwrap()
        .disconnect(0x80);
    connected(&mut events).await;
    client
        .subscribe("enhanced/data", QoS::AtLeastOnce)
        .await
        .unwrap();
    client
        .publish("enhanced/data", b"after-reconnect", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    delivered(&mut events, b"after-reconnect").await;
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert_eq!(broker.trace.created.load(Ordering::SeqCst), 2);
    assert_eq!(broker.trace.inputs.lock().unwrap().len(), 6);
    client.disconnect().await;
}

#[tokio::test]
async fn concurrent_rust_clients_keep_independent_authentication_state() {
    let broker = TestBroker::start(Duration::from_secs(3)).await;
    let count = Arc::new(AtomicUsize::new(0));
    let ((subscriber, mut events), (publisher, mut pub_events)) = tokio::join!(
        start(&broker, "subscriber", count.clone()),
        start(&broker, "publisher", count.clone())
    );
    tokio::join!(connected(&mut events), connected(&mut pub_events));
    subscriber
        .subscribe("concurrent/auth", QoS::AtLeastOnce)
        .await
        .unwrap();
    publisher
        .publish("concurrent/auth", b"independent", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    delivered(&mut events, b"independent").await;
    assert_eq!(count.load(Ordering::SeqCst), 2);
    let inputs = broker.trace.inputs.lock().unwrap().clone();
    for id in 0..2 {
        assert_eq!(
            inputs
                .iter()
                .filter(|(seen, _)| *seen == id)
                .map(|(_, data)| data.as_slice())
                .collect::<Vec<_>>(),
            [b"initial".as_slice(), b"response-1", b"response-2"]
        );
    }
    tokio::join!(subscriber.disconnect(), publisher.disconnect());
}
