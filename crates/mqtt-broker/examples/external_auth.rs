//! Inject an external authenticator for one listener and authorize by its returned user groups.

use std::sync::Arc;
use std::time::Duration;

use mqtt_broker::{AuthResult, Authenticator, BrokerConfig, BrokerShared};
use mqtt_client::{Client, ClientConfig, ClientEvent};
use mqtt_proto::packet::Connect;
use mqtt_proto::{ProtocolVersion, QoS};
use mqtt_router::{Router, SharedStrategy};
use tokio::net::TcpListener;

struct ExternalDirectoryAuth;

impl Authenticator for ExternalDirectoryAuth {
    fn authenticate(&self, connect: &Connect) -> AuthResult {
        if connect.username.as_deref() == Some("external")
            && connect.password.as_deref() == Some(b"demo-password")
        {
            AuthResult::Allow
        } else {
            AuthResult::Reject
        }
    }

    fn identity_groups(&self, _connect: &Connect, _principal: &str) -> Vec<String> {
        vec!["edge-operators".into()]
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let acl_path = std::env::temp_dir().join(format!(
        "mqtt-external-auth-acl-{}.json",
        std::process::id()
    ));
    std::fs::write(
        &acl_path,
        r##"{"groups":[{"group":"edge-operators","publish":["example/#"],"subscribe":["example/#"]}]}"##,
    )?;
    let shared = Arc::new(
        BrokerShared::builder(BrokerConfig {
            listeners: vec![uri.clone()],
            acl_file: Some(acl_path.to_string_lossy().into_owned()),
            require_auth: true,
            allow_insecure_listener: true,
            ..BrokerConfig::default()
        })
        .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
        .listener_auth(&uri, Arc::new(ExternalDirectoryAuth))
        .build()?,
    );
    let accept_shared = Arc::clone(&shared);
    let accept_uri = uri.clone();
    let broker = tokio::spawn(async move {
        mqtt_broker::accept_loop_for_listener(listener, accept_shared, accept_uri).await
    });

    let config = ClientConfig::new(&uri, "external-auth-example")
        .protocol_version(ProtocolVersion::V5)
        .credentials("external", "demo-password");
    let (client, mut events) = Client::connect(config).await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = events.recv().await {
            if matches!(event, ClientEvent::Connected) {
                return Ok::<(), std::io::Error>(());
            }
        }
        Err(std::io::Error::other("connection closed"))
    })
    .await??;
    client.subscribe("example/group", QoS::AtLeastOnce).await?;
    client
        .publish(
            "example/group",
            b"authorized by group",
            QoS::AtLeastOnce,
            false,
        )
        .await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = events.recv().await {
            if let ClientEvent::Message(message) = event
                && message.payload.as_ref() == b"authorized by group"
            {
                return Ok::<(), std::io::Error>(());
            }
        }
        Err(std::io::Error::other("message was not delivered"))
    })
    .await??;
    client.disconnect().await;
    shared.request_shutdown();
    broker.await??;
    let _ = std::fs::remove_file(acl_path);
    println!(
        "Injected listener authenticator resolved group `edge-operators`; group ACL authorized delivery."
    );
    Ok(())
}
