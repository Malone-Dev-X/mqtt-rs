use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use mqtt_broker::auth::AllowAllAcl;
use mqtt_broker::{BrokerConfig, BrokerShared};
use mqtt_codec::MqttCodec;
use mqtt_proto::packet::{Auth, Connect};
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_proto::{Packet, ProtocolVersion, ReasonCode};
use mqtt_router::{Router, SharedStrategy};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;

pub(super) use super::policy::METHOD;
use super::policy::{Policy, Trace};

pub(super) struct TestBroker {
    pub addr: String,
    pub trace: Arc<Trace>,
    pub shared: Arc<BrokerShared>,
}

impl TestBroker {
    pub async fn start(timeout: Duration) -> Self {
        Self::start_with_limit(timeout, mqtt_proto::DEFAULT_MAX_PACKET_SIZE).await
    }

    pub async fn start_with_limit(timeout: Duration, max_packet_size: u32) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let trace = Arc::new(Trace::default());
        let shared = Arc::new(
            BrokerShared::builder(BrokerConfig {
                connect_timeout: timeout,
                max_packet_size,
                allow_insecure_listener: true,
                ..BrokerConfig::default()
            })
            .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
            .auth(Arc::new(Policy(trace.clone())))
            .acl(Arc::new(AllowAllAcl))
            .build()
            .unwrap(),
        );
        let running = shared.clone();
        tokio::spawn(async move {
            let _ = mqtt_broker::accept_loop(listener, running).await;
        });
        Self {
            addr,
            trace,
            shared,
        }
    }

    pub async fn connect(&self, id: &str, data: &'static [u8]) -> Peer {
        let connect = Connect::new(ProtocolVersion::V5, id).props(
            [
                Property::AuthenticationMethod(METHOD.into()),
                Property::AuthenticationData(Bytes::from_static(data)),
            ]
            .into_iter()
            .collect(),
        );
        self.open(connect).await
    }

    pub async fn open(&self, connect: Connect) -> Peer {
        let stream = TcpStream::connect(&self.addr).await.unwrap();
        let mut peer = Peer(Framed::new(
            stream,
            MqttCodec::with_default_limit(ProtocolVersion::V5),
        ));
        peer.send(Packet::Connect(connect)).await;
        peer
    }
}

impl Drop for TestBroker {
    fn drop(&mut self) {
        self.shared.request_shutdown();
    }
}

pub(super) struct Peer(pub Framed<TcpStream, MqttCodec>);

impl Peer {
    pub async fn send(&mut self, packet: Packet) {
        self.0.send(packet).await.unwrap();
    }

    pub async fn recv(&mut self) -> Packet {
        tokio::time::timeout(Duration::from_secs(2), self.0.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    pub async fn challenge(&mut self, data: &[u8]) {
        let Packet::Auth(auth) = self.recv().await else {
            panic!("expected AUTH challenge");
        };
        assert_eq!(auth.reason, ReasonCode::ContinueAuthentication);
        assert_eq!(
            auth.props.get(PropertyId::AuthenticationMethod),
            Some(&Property::AuthenticationMethod(METHOD.into()))
        );
        assert_eq!(auth.data.as_ref(), data);
    }

    pub async fn respond(&mut self, data: &'static [u8]) {
        self.send(auth(ReasonCode::ContinueAuthentication, Some(METHOD), data))
            .await;
    }

    pub async fn closed(&mut self) {
        assert!(
            tokio::time::timeout(Duration::from_secs(2), self.0.next())
                .await
                .unwrap()
                .is_none()
        );
    }
}

pub(super) fn auth(reason: ReasonCode, method: Option<&str>, data: &'static [u8]) -> Packet {
    let props: Properties = method
        .into_iter()
        .map(|m| Property::AuthenticationMethod(m.into()))
        .collect();
    Packet::Auth(Auth {
        reason,
        props,
        data: Bytes::from_static(data),
    })
}
