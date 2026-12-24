use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use mqtt_broker::{BrokerShared, StoredSession};
use mqtt_codec::MqttCodec;
use mqtt_proto::packet::{Connect, Disconnect, Publish};
use mqtt_proto::properties::{Properties, Property};
use mqtt_proto::{Packet, PacketId, ProtocolVersion, QoS, ReasonCode, TopicName};
use mqtt_session::session::{OutboundPhase, StoredOutbound};
use std::{sync::Arc, time::Duration};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;

pub struct Peer {
    pub io: Framed<TcpStream, MqttCodec>,
    task: tokio::task::JoinHandle<TestResult>,
}

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

impl Peer {
    pub async fn connect(
        shared: Arc<BrokerShared>,
        clean_start: bool,
        present: bool,
    ) -> TestResult<Self> {
        Self::connect_as(shared, "saved", clean_start, present).await
    }

    pub async fn connect_as(
        shared: Arc<BrokerShared>,
        client_id: &str,
        clean_start: bool,
        present: bool,
    ) -> TestResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(async move {
            let (stream, addr) = listener.accept().await?;
            mqtt_broker::run_connection(Box::new(stream), addr.to_string(), shared).await?;
            Ok(())
        });
        let stream = TcpStream::connect(addr).await?;
        let mut io = Framed::new(stream, MqttCodec::with_default_limit(ProtocolVersion::V5));
        let mut props = Properties::new();
        props.insert(Property::SessionExpiryInterval(3600))?;
        props.insert(Property::ReceiveMaximum(1))?;
        io.send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: client_id.into(),
            clean_start,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props,
        }))
        .await?;
        let mut peer = Self { io, task };
        assert!(
            matches!(peer.next().await?, Packet::Connack(c) if c.session_present == present && c.reason == ReasonCode::Success)
        );
        Ok(peer)
    }

    pub async fn next(&mut self) -> TestResult<Packet> {
        Ok(tokio::time::timeout(Duration::from_secs(3), self.io.next())
            .await?
            .ok_or("broker closed")??)
    }

    pub async fn close(self) -> TestResult {
        self.finish(Properties::new()).await
    }

    pub async fn finish(mut self, props: Properties) -> TestResult {
        self.io
            .send(Packet::Disconnect(Disconnect {
                reason: ReasonCode::Success,
                props,
            }))
            .await?;
        drop(self.io);
        tokio::time::timeout(Duration::from_secs(3), self.task).await???;
        Ok(())
    }

    #[cfg(feature = "redb-store")]
    pub async fn crash(self) -> TestResult {
        self.task.abort();
        assert!(self.task.await.is_err_and(|error| error.is_cancelled()));
        drop(self.io);
        Ok(())
    }
}

/// Stop background broker tasks and release the last test handle before reopening a redb file.
pub async fn release_broker(shared: Arc<BrokerShared>) {
    shared.request_shutdown();
    for _ in 0..500 {
        if Arc::strong_count(&shared) == 1 {
            break;
        }
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    drop(shared);
}

pub fn seed(shared: &BrokerShared, count: u16) -> TestResult {
    shared
        .sessions
        .save_session(&StoredSession::new("saved", false).principal("anonymous"))?;
    for id in 1..=count {
        shared.messages.put_outbound_state(
            "saved",
            &StoredOutbound {
                publish: publish(id, QoS::AtLeastOnce)?,
                phase: OutboundPhase::AwaitingPuback,
                sequence: u64::from(id),
            },
        )?;
    }
    Ok(())
}

pub fn publish(id: u16, qos: QoS) -> TestResult<Publish> {
    Ok(Publish::new(
        TopicName::new("saved/topic")?,
        Bytes::from_static(b"saved-data"),
        qos,
    )
    .packet_id(Some(PacketId(id))))
}
