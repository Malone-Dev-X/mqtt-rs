use super::*;

#[test]
fn websocket_request_preserves_encoded_query_and_omits_userinfo() {
    for scheme in ["ws", "wss"] {
        let uri = MqttUri::parse(&format!(
            "{scheme}://user:secret@[::1]:8083/mqtt?token=a%2Fb%2Bc&flag&token=two&subprotocol=mqtt"
        ))
        .unwrap();
        let request = crate::websocket::build_ws_request(&uri).unwrap();
        assert_eq!(
            request.uri().path_and_query().unwrap().as_str(),
            "/mqtt?token=a%2Fb%2Bc&flag&token=two&subprotocol=mqtt"
        );
        assert_eq!(request.uri().authority().unwrap().as_str(), "[::1]:8083");
        assert!(request.headers().get("authorization").is_none());
    }
}

#[test]
fn uri_credentials_decode_percent_escapes_without_changing_plus() {
    let uri = MqttUri::parse("mqtt://us%65r%40%E4%B8%AD:p%3Ass+word%25@localhost").unwrap();
    assert_eq!(uri.username.as_deref(), Some("user@中"));
    assert_eq!(uri.password.as_deref(), Some("p:ss+word%"));
}

#[test]
fn non_utf8_uri_credentials_are_rejected() {
    assert!(MqttUri::parse("mqtt://user:%FF@localhost").is_err());
}

#[test]
fn socket_addr_brackets_ipv6_hosts() {
    let parsed = MqttUri::parse("mqtts://[::1]:8883").unwrap();
    assert_eq!(parsed.socket_addr(), "[::1]:8883");
    let manual = MqttUri {
        host: "::1".into(),
        ..parsed
    };
    assert_eq!(manual.socket_addr(), "[::1]:8883");
}
