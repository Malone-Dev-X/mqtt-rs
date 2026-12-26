//! Shared connection values; each Python facade owns its runtime and identity.

use mqtt_client::ClientConfig;
use mqtt_i18n::Localizer;
use mqtt_proto::{ProtocolVersion, packet::LastWill};
use mqtt_transport::TransportConfig;
use pyo3::PyResult;
use std::path::PathBuf;
use std::time::Duration;

pub(crate) const DEFAULT_PY_CLIENT_ID: &str = "mqtt-rs-py";

#[derive(Clone)]
pub(crate) struct ConnectionOptions {
    pub session_expiry_interval: Option<u32>,
    pub receive_maximum: Option<u16>,
    pub max_packet_size: Option<u32>,
    pub topic_alias_max: Option<u16>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub enhanced_auth: Option<mqtt_client::EnhancedAuth>,
    pub will: Option<LastWill>,
    pub protocol_version: ProtocolVersion,
    pub connect_timeout: Option<u64>,
    pub reconnect_initial: Option<u64>,
    pub reconnect_max: Option<u64>,
    pub clean_start: Option<bool>,
    pub persistence_path: Option<PathBuf>,
    pub transport_config: Option<TransportConfig>,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            session_expiry_interval: None,
            receive_maximum: None,
            max_packet_size: None,
            topic_alias_max: None,
            username: None,
            password: None,
            enhanced_auth: None,
            will: None,
            protocol_version: ProtocolVersion::V311,
            connect_timeout: None,
            reconnect_initial: None,
            reconnect_max: None,
            clean_start: None,
            persistence_path: None,
            transport_config: None,
        }
    }
}

impl ConnectionOptions {
    pub fn apply_to(&self, config: &mut ClientConfig) {
        config.session_expiry_interval = self.session_expiry_interval;
        config.receive_maximum = self
            .receive_maximum
            .unwrap_or(mqtt_proto::DEFAULT_RECEIVE_MAXIMUM);
        config.max_packet_size = self
            .max_packet_size
            .unwrap_or(mqtt_proto::DEFAULT_MAX_PACKET_SIZE);
        config.topic_alias_max = self.topic_alias_max;
        config.protocol_version = self.protocol_version;
        config.username = self.username.clone();
        config.password = self.password.clone();
        config.enhanced_auth = self.enhanced_auth.clone();
        config.will = self.will.clone();
        if let Some(clean_start) = self.clean_start {
            config.clean_start = clean_start;
        }
        if let Some(path) = &self.persistence_path {
            config.persistence_path = Some(path.clone());
        }
        if let Some(delay) = self.reconnect_initial {
            config.reconnect_initial = Duration::from_millis(delay);
        }
        if let Some(delay) = self.reconnect_max {
            config.reconnect_max = Duration::from_millis(delay);
        }
        if let Some(transport) = &self.transport_config {
            config.transport_config = transport.clone();
        }
    }

    pub fn reconnect_delay_set(&mut self, min_delay: u64, max_delay: u64) {
        self.reconnect_initial = Some(min_delay);
        self.reconnect_max = Some(max_delay);
    }

    pub fn username_pw_set(&mut self, username: String, password: Option<String>) {
        self.username = Some(username);
        self.password = password;
    }

    pub fn tls_set(
        &mut self,
        ca_pem: Option<Vec<u8>>,
        cert_pem: Option<Vec<u8>>,
        key_pem: Option<Vec<u8>>,
    ) {
        self.transport_config = Some(TransportConfig {
            ca_pem,
            client_cert_pem: cert_pem,
            client_key_pem: key_pem,
        });
    }

    pub fn set_protocol_version(&mut self, localizer: &Localizer, version: &str) -> PyResult<()> {
        self.protocol_version = crate::localization::protocol(localizer, version)?;
        Ok(())
    }

    pub fn set_will(
        &mut self,
        localizer: &Localizer,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
    ) -> PyResult<()> {
        self.will = Some(crate::localization::will(
            localizer, topic, payload, qos, retain,
        )?);
        Ok(())
    }
}
