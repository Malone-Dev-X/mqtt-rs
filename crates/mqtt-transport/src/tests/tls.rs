//! TLS/WSS broker round trips and configuration failure paths.
//!
//! Uses the shared test certificates in `crates/mqtt-py/tests/certs` (CA-signed
//! for `localhost` and `127.0.0.1`).
use super::*;

const CA: &[u8] = include_bytes!("../../../mqtt-py/tests/certs/ca.crt");
const SERVER_CERT: &[u8] = include_bytes!("../../../mqtt-py/tests/certs/server.crt");
const SERVER_KEY: &[u8] = include_bytes!("../../../mqtt-py/tests/certs/server.key");
const CLIENT_CERT: &[u8] = include_bytes!("../../../mqtt-py/tests/certs/client.crt");
const CLIENT_KEY: &[u8] = include_bytes!("../../../mqtt-py/tests/certs/client.key");

fn server_config() -> ListenerConfig {
    ListenerConfig {
        cert_pem: Some(SERVER_CERT.to_vec()),
        key_pem: Some(SERVER_KEY.to_vec()),
        ..ListenerConfig::default()
    }
}

fn client_config() -> TransportConfig {
    TransportConfig {
        ca_pem: Some(CA.to_vec()),
        ..TransportConfig::default()
    }
}

mod handshake;
mod materials;
