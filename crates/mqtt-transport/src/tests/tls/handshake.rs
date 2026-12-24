use super::*;

#[tokio::test]
async fn tls_roundtrip_transfers_bytes_and_reports_peer() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let server_uri = MqttUri::parse("mqtts://127.0.0.1:0").unwrap();
    let listener = listen(&server_uri, &server_config()).await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (mut stream, peer) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 4];
        stream.read_exact(&mut buffer).await.unwrap();
        stream.write_all(b"pong").await.unwrap();
        stream.flush().await.unwrap();
        (buffer, peer)
    });

    let client_uri = MqttUri::parse(&format!("mqtts://{addr}")).unwrap();
    let mut client = connect(&client_uri, &client_config()).await.unwrap();
    client.write_all(b"ping").await.unwrap();
    client.flush().await.unwrap();
    let mut reply = [0u8; 4];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"pong");

    let (received, peer) = server.await.unwrap();
    assert_eq!(&received, b"ping");
    assert_eq!(peer.ip(), std::net::IpAddr::from([127, 0, 0, 1]));
}

#[tokio::test]
async fn client_rejects_a_server_signed_by_an_unknown_ca() -> Result<(), Box<dyn std::error::Error>>
{
    // The default client trusts only the bundled Mozilla roots, so the
    // self-signed test server must be rejected during the handshake.
    let server_uri = MqttUri::parse("mqtts://127.0.0.1:0").unwrap();
    let listener = listen(&server_uri, &server_config()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = listener.accept().await;
    });

    let client_uri = MqttUri::parse(&format!("mqtts://{addr}")).unwrap();
    let result = connect(&client_uri, &TransportConfig::default()).await;
    let Err(error) = result else {
        return Err("untrusted server must not complete the handshake".into());
    };
    assert!(
        matches!(error, TransportError::Connect(_) | TransportError::Io(_)),
        "unexpected error: {error:?}"
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn mtls_requires_and_accepts_a_client_certificate() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mtls_server = ListenerConfig {
        client_ca_pem: Some(CA.to_vec()),
        ..server_config()
    };
    let server_uri = MqttUri::parse("mqtts://127.0.0.1:0").unwrap();
    let listener = listen(&server_uri, &mtls_server).await.unwrap();
    let addr = listener.local_addr().unwrap();

    let client_uri = MqttUri::parse(&format!("mqtts://{addr}")).unwrap();
    let mut client_cfg = client_config();
    client_cfg.client_cert_pem = Some(CLIENT_CERT.to_vec());
    client_cfg.client_key_pem = Some(CLIENT_KEY.to_vec());

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 2];
        stream.read_exact(&mut buffer).await.unwrap();
        stream.write_all(b"ok").await.unwrap();
        stream.flush().await.unwrap();
    });
    let mut client = connect(&client_uri, &client_cfg).await.unwrap();
    client.write_all(b"hi").await.unwrap();
    client.flush().await.unwrap();
    let mut reply = [0u8; 2];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"ok");
    server.await.unwrap();
}

#[tokio::test]
async fn mtls_rejects_a_client_without_a_certificate() {
    let mtls_server = ListenerConfig {
        client_ca_pem: Some(CA.to_vec()),
        ..server_config()
    };
    let server_uri = MqttUri::parse("mqtts://127.0.0.1:0").unwrap();
    let listener = listen(&server_uri, &mtls_server).await.unwrap();
    let addr = listener.local_addr().unwrap();

    // accept_or_skip classifies the failed server-side handshake as a
    // connection-level failure, leaving the listener usable.
    let server = tokio::spawn(async move { listener.accept_or_skip().await });

    let client_uri = MqttUri::parse(&format!("mqtts://{addr}")).unwrap();
    let client = connect(&client_uri, &client_config()).await;
    // Either the client sees the alert or its stream breaks on first write;
    // the server side must skip the connection rather than fail the listener.
    let skipped = tokio::time::timeout(std::time::Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(skipped.is_none(), "anonymous client must be skipped");
    drop(client);
}

#[tokio::test]
async fn wss_roundtrip_transfers_bytes() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let server_uri = MqttUri::parse("wss://127.0.0.1:0/mqtt?subprotocol=mqtt").unwrap();
    let listener = listen(&server_uri, &server_config()).await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 4];
        stream.read_exact(&mut buffer).await.unwrap();
        stream.write_all(b"done").await.unwrap();
        stream.flush().await.unwrap();
        buffer
    });
    let client_uri = MqttUri::parse(&format!("wss://{addr}/mqtt?subprotocol=mqtt")).unwrap();
    let mut client = connect(&client_uri, &client_config()).await.unwrap();
    client.write_all(b"data").await.unwrap();
    client.flush().await.unwrap();
    let mut reply = [0u8; 4];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"done");
    assert_eq!(&server.await.unwrap(), b"data");
}
