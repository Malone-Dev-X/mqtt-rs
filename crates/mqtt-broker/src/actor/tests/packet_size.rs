use super::*;
use crate::auth::Identity;
use crate::error::BrokerError;
use futures::{SinkExt, StreamExt};
use mqtt_codec::MqttCodec;
use mqtt_proto::{Message, PacketId, PropertyId, TopicFilter, TopicName};
use mqtt_router::RecipientBuffers;
use tokio::io::DuplexStream;
use tokio::time::timeout;
use tokio_util::codec::Framed;

mod delivery;
mod durable;
mod failures;
mod negotiation;
mod queue_admission;
#[cfg(feature = "redb-store")]
mod redb;
mod stream;

type Peer = Framed<DuplexStream, MqttCodec>;
type Task = tokio::task::JoinHandle<Result<(), BrokerError>>;

async fn open(shared: &Arc<BrokerShared>, connect: Connect) -> (Peer, Task) {
    let (server, client) = tokio::io::duplex(2 * 1024 * 1024);
    let shared = shared.clone();
    let version = connect.protocol_version;
    let task = tokio::spawn(async move {
        run_connection(Box::new(stream::TestStream(server)), "size".into(), shared).await
    });
    let mut peer = Framed::new(client, MqttCodec::new(version, u32::MAX));
    peer.send(Packet::Connect(connect)).await.unwrap();
    (peer, task)
}

async fn next(peer: &mut Peer) -> Option<Packet> {
    // Loaded Windows CI runners can exceed two seconds during redb setup/catch-up.
    timeout(Duration::from_secs(10), peer.next())
        .await
        .unwrap()
        .map(Result::unwrap)
}

fn request(id: &str, max: u32) -> Connect {
    Connect::new(ProtocolVersion::V5, id)
        .props([Property::MaximumPacketSize(max)].into_iter().collect())
}

fn message(size: usize) -> Message {
    Message::new(
        TopicName::new("t").unwrap(),
        Bytes::from(vec![0; size]),
        QoS::AtLeastOnce,
    )
}

fn identity() -> Identity {
    Identity {
        principal: "anonymous".into(),
        client_id: "size".into(),
        groups: Vec::new(),
    }
}
