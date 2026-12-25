//! Initial MQTT 5 enhanced authentication and reauthentication with a local broker.
//! The fixed challenge/proof bytes illustrate the API, not a production credential algorithm.

use bytes::Bytes;
use mqtt_broker::auth::Identity;
use mqtt_broker::{
    AllowAllAcl, AuthReply, AuthResult, Authenticator, BrokerConfig, BrokerShared,
    EnhancedAuthSession,
};
use mqtt_client::{AuthSession, Client, ClientConfig, ClientError, ClientEvent, EnhancedAuth};
use mqtt_proto::packet::Connect;
use mqtt_proto::properties::{Property, PropertyId};
use mqtt_proto::{ProtocolVersion, QoS};
use mqtt_router::{Router, SharedStrategy};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

const METHOD: &str = "example-challenge";

struct Policy;
struct ServerExchange {
    round: u8,
}
struct ClientExchange {
    round: u8,
}

impl Authenticator for Policy {
    fn authenticate(&self, _: &Connect) -> AuthResult {
        AuthResult::Reject
    }

    fn begin_enhanced_auth(&self, connect: &Connect) -> Option<Box<dyn EnhancedAuthSession>> {
        matches!(connect.props.get(PropertyId::AuthenticationMethod),
            Some(Property::AuthenticationMethod(method)) if method == METHOD)
        .then(|| Box::new(ServerExchange { round: 0 }) as Box<dyn EnhancedAuthSession>)
    }

    fn auth_challenge(&self, _: &Identity, data: &[u8]) -> AuthReply {
        // Fixed tokens identify the round in this stateless demonstration.
        let (result, data): (_, &'static [u8]) = match data {
            b"hello" => (AuthResult::Continue, b"challenge-1"),
            b"response-1" => (AuthResult::Continue, b"challenge-2"),
            b"response-2" => (AuthResult::Allow, b"server-proof"),
            _ => (AuthResult::Reject, b""),
        };
        AuthReply {
            result,
            data: Bytes::from_static(data),
        }
    }
}

impl EnhancedAuthSession for ServerExchange {
    fn step(&mut self, data: &[u8]) -> AuthReply {
        let (result, data): (_, &'static [u8]) = match (self.round, data) {
            (0, b"hello") => (AuthResult::Continue, b"challenge-1"),
            (1, b"response-1") => (AuthResult::Continue, b"challenge-2"),
            (2, b"response-2") => (AuthResult::Allow, b"server-proof"),
            _ => (AuthResult::Reject, b""),
        };
        self.round += 1;
        AuthReply {
            result,
            data: Bytes::from_static(data),
        }
    }
}

impl AuthSession for ClientExchange {
    fn initial_data(&mut self) -> Result<Bytes, ClientError> {
        Ok(Bytes::from_static(b"hello"))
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let shared = Arc::new(
        BrokerShared::builder(BrokerConfig {
            allow_insecure_listener: true,
            ..BrokerConfig::default()
        })
        .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
        .auth(Arc::new(Policy))
        .acl(Arc::new(AllowAllAcl))
        .build()?,
    );
    let running = shared.clone();
    let broker = tokio::spawn(async move { mqtt_broker::accept_loop(listener, running).await });
    let config = ClientConfig::new(uri, "enhanced-auth-example")
        .protocol_version(ProtocolVersion::V5)
        .enhanced_auth(EnhancedAuth::new(METHOD, || {
            Box::new(ClientExchange { round: 0 })
        }));
    let (client, mut events) = Client::connect(config).await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = events.recv().await {
            if matches!(event, ClientEvent::Connected) {
                return Ok(());
            }
        }
        Err(std::io::Error::other(
            "client stopped before authentication completed",
        ))
    })
    .await??;
    client.reauthenticate().await?;
    client
        .subscribe("example/authenticated", QoS::AtLeastOnce)
        .await?;
    client
        .publish(
            "example/authenticated",
            b"hello after authentication",
            QoS::AtLeastOnce,
            false,
        )
        .await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = events.recv().await {
            if let ClientEvent::Message(message) = event {
                if message.payload.as_ref() == b"hello after authentication" {
                    return Ok(());
                }
                return Err(std::io::Error::other("unexpected message"));
            }
        }
        Err(std::io::Error::other("client stopped before delivery"))
    })
    .await??;
    client.disconnect().await;
    shared.request_shutdown();
    broker.await??;
    println!(
        "Initial authentication and reauthentication: both proofs verified, message delivered."
    );
    Ok(())
}
