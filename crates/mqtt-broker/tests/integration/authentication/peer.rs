use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use mqtt_broker::auth::{AllowAllAcl, AuthReply, AuthResult, Authenticator, Identity};
use mqtt_broker::{BrokerConfig, BrokerShared};
use mqtt_codec::MqttCodec;
use mqtt_proto::packet::{Auth, Connect};
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_proto::{Packet, ProtocolVersion, ReasonCode};
use mqtt_router::{Router, SharedStrategy};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;

pub(super) const METHOD: &str = "test-reauth";

struct TestAuth(Arc<AtomicUsize>);

impl Authenticator for TestAuth {
    fn authenticate(&self, _connect: &Connect) -> AuthResult {
        AuthResult::Allow
    }

    fn auth_challenge(&self, _identity: &Identity, data: &[u8]) -> AuthReply {
        self.0.fetch_add(1, Ordering::SeqCst);
        let (result, data) = match data {
            b"continue" => (AuthResult::Continue, Bytes::from_static(b"challenge")),
            b"allow" => (AuthResult::Allow, Bytes::from_static(b"proof")),
            b"" => (AuthResult::Continue, Bytes::new()),
            b"empty-final" => (AuthResult::Allow, Bytes::new()),
            b"maximum" => (AuthResult::Allow, Bytes::from(vec![42; 65535])),
            b"long-challenge" => (AuthResult::Continue, Bytes::from(vec![42; 65536])),
            b"long-proof" => (AuthResult::Allow, Bytes::from(vec![42; 65536])),
            _ => (AuthResult::Reject, Bytes::from_static(b"private")),
        };
        AuthReply { result, data }
    }
}

pub(super) struct TestBroker {
    addr: String,
    calls: Arc<AtomicUsize>,
    shared: Arc<BrokerShared>,
}

impl TestBroker {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let calls = Arc::new(AtomicUsize::new(0));
        let shared = Arc::new(
            BrokerShared::builder(BrokerConfig {
                allow_insecure_listener: true,
                ..BrokerConfig::default()
            })
            .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
            .auth(Arc::new(TestAuth(calls.clone())))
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
            calls,
            shared,
        }
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub async fn connect(&self, client_id: &str, method: Option<&str>) -> Peer {
        self.connect_with_limit(client_id, method, None).await
    }

    pub async fn connect_with_limit(
        &self,
        client_id: &str,
        method: Option<&str>,
        limit: Option<u32>,
    ) -> Peer {
        let stream = TcpStream::connect(&self.addr).await.unwrap();
        let mut peer = Peer(Framed::new(
            stream,
            MqttCodec::with_default_limit(ProtocolVersion::V5),
        ));
        let props = method
            .map(|m| Property::AuthenticationMethod(m.into()))
            .into_iter()
            .chain(limit.map(Property::MaximumPacketSize))
            .collect();
        peer.send(Packet::Connect(
            Connect::new(ProtocolVersion::V5, client_id).props(props),
        ))
        .await;
        let Packet::Connack(connack) = peer.recv().await else {
            panic!("expected CONNACK");
        };
        assert_eq!(connack.reason, ReasonCode::Success);
        assert_eq!(
            connack.props.get(PropertyId::AuthenticationMethod),
            method
                .map(|method| Property::AuthenticationMethod(method.to_owned()))
                .as_ref()
        );
        peer
    }
}

impl Drop for TestBroker {
    fn drop(&mut self) {
        self.shared.request_shutdown();
    }
}

pub(super) struct Peer(Framed<TcpStream, MqttCodec>);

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

    pub async fn auth(&mut self, reason: ReasonCode, method: Option<&str>, data: &'static [u8]) {
        self.send(Packet::Auth(Auth {
            reason,
            props: method_props(method),
            data: Bytes::from_static(data),
        }))
        .await;
    }

    pub async fn expect_auth(&mut self, reason: ReasonCode) {
        let data: &[u8] = match reason {
            ReasonCode::ContinueAuthentication => b"challenge",
            ReasonCode::Success => b"proof",
            _ => panic!("unexpected server AUTH reason"),
        };
        self.expect_auth_data(reason, data).await;
    }

    pub async fn expect_auth_data(&mut self, reason: ReasonCode, data: &[u8]) {
        match self.recv().await {
            Packet::Auth(auth) => {
                assert_eq!(auth.reason, reason);
                assert!(auth.data.as_ref() == data, "unexpected AUTH data");
                assert!(matches!(auth.props.get(PropertyId::AuthenticationMethod),
                    Some(Property::AuthenticationMethod(method)) if method == METHOD));
            }
            other => panic!("expected AUTH {reason:?}, got {other:?}"),
        }
    }

    pub async fn expect_closed(&mut self, reason: ReasonCode) {
        assert!(
            matches!(self.recv().await, Packet::Disconnect(d) if d.reason == reason && d.props.is_empty())
        );
        self.expect_eof().await;
    }

    pub async fn expect_eof(&mut self) {
        assert!(
            tokio::time::timeout(Duration::from_secs(2), self.0.next())
                .await
                .unwrap()
                .is_none()
        );
    }
}

fn method_props(method: Option<&str>) -> Properties {
    method
        .into_iter()
        .map(|m| Property::AuthenticationMethod(m.into()))
        .collect()
}
