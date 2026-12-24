use super::*;
use http::header::SEC_WEBSOCKET_PROTOCOL;

#[test]
fn mqtt_can_be_one_of_several_offered_websocket_subprotocols()
-> Result<(), Box<dyn std::error::Error>> {
    for values in [
        vec!["mqtt"],
        vec!["chat, mqtt"],
        vec!["mqtt, chat"],
        vec!["chat", "mqtt"],
    ] {
        let mut request = http::Request::builder();
        for value in values {
            request = request.header(SEC_WEBSOCKET_PROTOCOL, value);
        }
        let response = http::Response::builder().status(101).body(())?;
        let response = ws_subprotocol_gate(&request.body(())?, response)
            .map_err(|error| format!("MQTT subprotocol was rejected: {error:?}"))?;
        assert_eq!(response.headers()[SEC_WEBSOCKET_PROTOCOL], "mqtt");
        assert_eq!(response.status(), http::StatusCode::SWITCHING_PROTOCOLS);
    }
    Ok(())
}

#[test]
fn missing_or_unsupported_subprotocol_gets_an_http_client_error()
-> Result<(), Box<dyn std::error::Error>> {
    for value in [None, Some("chat"), Some("mqttv3.1"), Some("MQTT")] {
        let mut request = http::Request::builder();
        if let Some(value) = value {
            request = request.header(SEC_WEBSOCKET_PROTOCOL, value);
        }
        let response = http::Response::builder().status(101).body(())?;
        let Err(error) = ws_subprotocol_gate(&request.body(())?, response) else {
            return Err("missing MQTT subprotocol was accepted".into());
        };
        assert!(error.status().is_client_error(), "{error:?}");
    }
    Ok(())
}

#[tokio::test]
async fn client_rejects_a_server_that_does_not_select_mqtt()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let uri = MqttUri::parse(&format!("ws://{}/mqtt", listener.local_addr()?))?;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        tokio_tungstenite::accept_async(stream).await
    });
    let result = crate::connect(&uri, &crate::TransportConfig::default()).await;
    assert!(result.is_err(), "server must select the MQTT subprotocol");
    let _ = server.await?;
    Ok(())
}
