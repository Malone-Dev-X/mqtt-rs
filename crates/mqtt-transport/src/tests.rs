//! URI parsing and scheme detection tests.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use crate::{ListenerConfig, MqttUri, Scheme, TransportConfig, TransportError, connect, listen};

mod tls;
mod uri;

#[tokio::test]
async fn mqtts_listen_requires_material() {
    // TLS listener: missing certificates → typed TlsConfig error, no panic.
    let u = MqttUri::parse("mqtts://127.0.0.1:8883").unwrap();
    let res = listen(&u, &ListenerConfig::default()).await;
    assert!(matches!(res, Err(TransportError::TlsConfig(_))));
}

#[tokio::test]
async fn ws_listen_serves() {
    // WS server listening is implemented; successful bind returns Listener.
    let u = MqttUri::parse("ws://127.0.0.1:0/mqtt?subprotocol=mqtt").unwrap();
    let res = listen(&u, &ListenerConfig::default()).await;
    assert!(res.is_ok());
    let addr = res.unwrap().local_addr().unwrap();
    assert!(addr.ip().is_loopback());
}

#[tokio::test]
async fn ws_broker_roundtrip() {
    // Bidirectional WS client/server byte bridge (MQTT packets may span WS frames).
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    const PAYLOAD: &[u8] = b"\x00\x01\x02\x03mqtt";
    const REPLY: &[u8] = b"pong4";
    let u = MqttUri::parse("ws://127.0.0.1:0/mqtt?subprotocol=mqtt").unwrap();
    let listener = listen(&u, &ListenerConfig::default()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cu = MqttUri::parse(&format!("ws://{addr}/mqtt?subprotocol=mqtt")).unwrap();

    // Run server accept + echo in a separate task to avoid client handshake deadlock on one thread.
    let server_task = tokio::spawn(async move {
        let (mut server, _peer) = listener.accept().await.unwrap();
        let mut inbuf = [0u8; PAYLOAD.len()];
        server.read_exact(&mut inbuf).await.unwrap();
        server.write_all(REPLY).await.unwrap();
        server.flush().await.unwrap();
        inbuf
    });

    let mut client = connect(&cu, &TransportConfig::default()).await.unwrap();
    client.write_all(PAYLOAD).await.unwrap();
    client.flush().await.unwrap();
    let mut rbuf = [0u8; REPLY.len()];
    client.read_exact(&mut rbuf).await.unwrap();
    assert_eq!(rbuf, REPLY);

    let inbuf = server_task.await.unwrap();
    assert_eq!(inbuf, PAYLOAD);
}

#[test]
fn tcp_uri_defaults_1883() {
    let u = MqttUri::parse("mqtt://0.0.0.0:1883").unwrap();
    assert_eq!(u.scheme, Scheme::Tcp);
    assert_eq!(u.host, "0.0.0.0");
    assert_eq!(u.port, 1883);
}

#[test]
fn tls_uri_defaults_8883() {
    let u = MqttUri::parse("mqtts://broker.example.com").unwrap();
    assert_eq!(u.scheme, Scheme::Tls);
    assert_eq!(u.port, 8883);
    assert!(u.scheme.is_tls());
}

#[test]
fn ws_uri_requires_mqtt_subprotocol() {
    let u = MqttUri::parse("ws://0.0.0.0:8083/mqtt?subprotocol=mqtt").unwrap();
    assert_eq!(u.scheme, Scheme::Ws);
    assert_eq!(u.path, "/mqtt");
    assert_eq!(u.subprotocol.as_deref(), Some("mqtt"));
    assert!(u.scheme.is_ws());
    // Invalid subprotocol.
    assert!(MqttUri::parse("ws://h/mqtt?subprotocol=chat").is_err());
}

#[test]
fn unknown_scheme_rejected() {
    assert!(MqttUri::parse("http://host:1883").is_err());
}

#[test]
fn missing_host_rejected() {
    // URL without a host.
    assert!(MqttUri::parse("mqtt://").is_err() || MqttUri::parse("mqtt:///path").is_err());
}

#[test]
fn ca_pem_must_contain_certificate() {
    // Fail secure: nonempty ca_pem without parseable certificates (garbage/truncated) → TlsConfig;
    // never silently use an empty trust store (bypassed TLS validation is insecure).
    let cfg = TransportConfig {
        ca_pem: Some(b"not-a-pem".to_vec()),
        ..TransportConfig::default()
    };
    let res = crate::tls::build_client_tls_config(&cfg);
    assert!(
        matches!(res, Err(TransportError::TlsConfig(_))),
        "garbage ca_pem must reject, got {res:?}"
    );
}

#[test]
fn client_without_ca_trusts_bundled_public_roots() {
    // mqtts/wss must verify public brokers without an explicit CA; an empty store rejected every
    // public chain with UnknownIssuer.
    let roots = crate::tls::client_roots(None).expect("default trust store");
    assert!(
        roots.len() > 100,
        "expected the bundled Mozilla roots, got {}",
        roots.len()
    );
}

#[test]
fn client_cert_material_invalid_rejected() {
    // Invalid client certificate/key → typed error, no panic or silent failure.
    let cfg = TransportConfig {
        client_cert_pem: Some(b"garbage".to_vec()),
        client_key_pem: Some(b"garbage".to_vec()),
        ..TransportConfig::default()
    };
    let res = crate::tls::build_client_tls_config(&cfg);
    assert!(res.is_err());
}

#[test]
fn tls_material_errors_preserve_typed_config_reasons_and_causes()
-> Result<(), Box<dyn std::error::Error>> {
    use std::error::Error;

    let missing = crate::tls::build_server_acceptor(&ListenerConfig::default());
    assert!(matches!(
        missing,
        Err(TransportError::TlsConfig(
            crate::TlsConfigError::MissingCertificate
        ))
    ));

    let empty = crate::tls::build_server_acceptor(&ListenerConfig {
        cert_pem: Some(Vec::new()),
        key_pem: Some(b"key".to_vec()),
        ..ListenerConfig::default()
    });
    assert!(matches!(
        empty,
        Err(TransportError::TlsConfig(
            crate::TlsConfigError::EmptyCertificate
        ))
    ));

    let invalid = crate::tls::build_client_tls_config(&TransportConfig {
        ca_pem: Some(b"-----BEGIN CERTIFICATE-----\ninvalid".to_vec()),
        ..TransportConfig::default()
    });
    let Err(TransportError::TlsMaterial(source)) = invalid else {
        return Err("invalid certificate should retain its parsing source".into());
    };
    assert!(Error::source(&TransportError::TlsMaterial(source)).is_some());
    Ok(())
}
