use super::*;
use crate::auth::Identity;
use crate::error::BrokerError;
use crate::store::{MessageStore, StoreResult};
use mqtt_codec::MqttCodec;
use mqtt_proto::{Message, PacketId, TopicName};
use mqtt_router::{RecipientBuffers, Router};
use mqtt_session::session::StoredOutbound;
use tokio::io::AsyncReadExt;
use tokio_util::codec::FramedWrite;

pub(super) struct FailedWrites;

#[tokio::test]
async fn packet_write_failure_retains_codec_and_io_sources() {
    let (writer, reader) = tokio::io::duplex(64);
    drop(reader);
    let mut framed = FramedWrite::new(writer, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let error = super::super::actions::send_packet(&mut framed, Packet::Pingresp)
        .await
        .unwrap_err();
    assert!(matches!(error, BrokerError::Transport(_)));
    let mut codec = false;
    let mut io = false;
    let mut source = std::error::Error::source(&error);
    while let Some(current) = source {
        codec |= current.downcast_ref::<mqtt_codec::CodecError>().is_some();
        io |= current.downcast_ref::<std::io::Error>().is_some();
        source = current.source();
    }
    assert!(codec && io, "packet write lost its original sources");
}

impl MessageStore for FailedWrites {
    fn enqueue_offline(
        &self,
        _: &str,
        _: &Message,
        _: Option<Instant>,
        _: crate::store::OfflineLimits,
    ) -> StoreResult<bool> {
        Err(BrokerError::Store("injected commit failure".into()))
    }
    fn next_offline(&self, _: &str) -> StoreResult<Option<crate::store::StoredOffline>> {
        Ok(None)
    }
    fn promote_offline(
        &self,
        _: &str,
        _: u64,
        _: Option<&mqtt_session::session::StoredOutbound>,
    ) -> StoreResult<bool> {
        Err(BrokerError::Store("injected commit failure".into()))
    }
    fn clear_offline(&self, _: &str) -> StoreResult<()> {
        Err(BrokerError::Store("injected commit failure".into()))
    }
    fn purge_expired_offline(&self, _: Instant) -> StoreResult<usize> {
        Ok(0)
    }

    fn put_outbound(&self, _: &str, _: &Publish) -> StoreResult<()> {
        Err(BrokerError::Store("injected commit failure".into()))
    }
    fn put_outbound_state(&self, _: &str, _: &StoredOutbound) -> StoreResult<()> {
        Err(BrokerError::Store("injected commit failure".into()))
    }
    fn clear_outbound(&self, _: &str, _: u16) -> StoreResult<()> {
        Err(BrokerError::Store("injected commit failure".into()))
    }
    fn list_outbound(&self, _: &str) -> StoreResult<Vec<Publish>> {
        Ok(Vec::new())
    }
    fn list_outbound_state(&self, _: &str) -> StoreResult<Vec<StoredOutbound>> {
        Ok(Vec::new())
    }
    fn put_inbound(&self, _: &str, _: &Publish) -> StoreResult<()> {
        Err(BrokerError::Store("injected commit failure".into()))
    }
    fn clear_inbound(&self, _: &str, _: u16) -> StoreResult<()> {
        Err(BrokerError::Store("injected commit failure".into()))
    }
    fn list_inbound(&self, _: &str) -> StoreResult<Vec<Publish>> {
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn failed_store_prevents_protocol_acknowledgment_and_outbound_write() {
    let shared = Arc::new(
        BrokerShared::builder(BrokerConfig::default())
            .router(Arc::new(Router::new(RouterStrategy::RoundRobin)))
            .messages(Arc::new(FailedWrites))
            .build()
            .unwrap(),
    );
    let identity = Identity {
        principal: "alice".into(),
        client_id: "failure".into(),
        groups: Vec::new(),
    };
    let publish = Publish::new(
        TopicName::new("failure/in").unwrap(),
        Bytes::from_static(b"uncommitted"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(1)));
    for event in [
        Event::Inbound(Packet::Publish(publish)),
        Event::Send(Message::new(
            TopicName::new("failure/out").unwrap(),
            Bytes::from_static(b"uncommitted"),
            QoS::AtLeastOnce,
        )),
    ] {
        let mut session = Session::new(SessionConfig::new(SessionRole::Server));
        let actions = session.handle(event, Instant::now());
        let (writer, mut reader) = tokio::io::duplex(1024);
        let mut framed =
            FramedWrite::new(writer, MqttCodec::with_default_limit(ProtocolVersion::V5));
        let result = super::super::actions::apply(
            actions,
            &shared,
            "failure",
            &identity,
            &mut framed,
            &mut RecipientBuffers::new(),
            &mut session,
        )
        .await;
        assert!(matches!(result, Err(BrokerError::Store(_))));
        drop(framed);
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        assert!(bytes.is_empty(), "uncommitted state reached the wire");
    }
}

#[tokio::test]
async fn failed_inbound_completion_cannot_send_pubcomp() {
    let shared = Arc::new(
        BrokerShared::builder(BrokerConfig::default())
            .router(Arc::new(Router::new(RouterStrategy::RoundRobin)))
            .messages(Arc::new(FailedWrites))
            .build()
            .unwrap(),
    );
    let identity = Identity {
        principal: "alice".into(),
        client_id: "failure".into(),
        groups: Vec::new(),
    };
    let mut session = Session::new(SessionConfig::new(SessionRole::Server));
    session.restore_inbound(
        Publish::new(
            TopicName::new("completion").unwrap(),
            Bytes::from_static(b"pending"),
            QoS::ExactlyOnce,
        )
        .packet_id(Some(PacketId(1))),
    );
    let actions = session.handle(
        Event::Inbound(Packet::Pubrel(mqtt_proto::packet::Pubrel {
            packet_id: PacketId(1),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        Instant::now(),
    );
    let (writer, mut reader) = tokio::io::duplex(1024);
    let mut framed = FramedWrite::new(writer, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let result = super::super::actions::apply(
        actions,
        &shared,
        "failure",
        &identity,
        &mut framed,
        &mut RecipientBuffers::new(),
        &mut session,
    )
    .await;
    assert!(matches!(result, Err(BrokerError::Store(_))));
    drop(framed);
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes).await.unwrap();
    assert!(
        bytes.is_empty(),
        "PUBCOMP escaped before inbound completion committed"
    );
}
