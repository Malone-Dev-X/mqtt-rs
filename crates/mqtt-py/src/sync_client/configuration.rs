//! Connection options set before the engine starts.

use super::Client;
use pyo3::prelude::*;

#[pymethods]
impl Client {
    /// Configure MQTT 5 enhanced authentication before connecting.
    /// Each connection attempt and reauthentication calls `factory()` for a fresh session
    /// with `initial_data() -> bytes`, `respond(challenge: bytes) -> bytes` and `finish(data: bytes) -> None`.
    /// Return promptly on the engine thread and never reenter this client. Raise to reject
    /// the final proof. Errors hide callback details and authentication data.
    fn set_enhanced_auth(&mut self, method: String, factory: Bound<'_, PyAny>) -> PyResult<()> {
        self.options
            .set_enhanced_auth(&self.localizer, method, factory)
    }

    /// MQTT 5 Session Expiry Interval; None omits the property.
    #[getter]
    fn session_expiry_interval(&self) -> Option<u32> {
        self.options.session_expiry_interval
    }

    /// Local MQTT 5 Receive Maximum; None uses the engine default.
    #[getter]
    fn receive_maximum(&self) -> Option<u16> {
        self.options.receive_maximum
    }

    /// Local receive limit in complete packet bytes; None uses the engine default.
    #[getter]
    fn max_packet_size(&self) -> Option<u32> {
        self.options.max_packet_size
    }

    /// Local MQTT 5 Topic Alias Maximum; None omits the property.
    #[getter]
    fn topic_alias_max(&self) -> Option<u16> {
        self.options.topic_alias_max
    }

    /// Set the engine initialization timeout in seconds; None waits indefinitely.
    fn set_connect_timeout(&mut self, _py: Python, timeout: Option<u64>) -> PyResult<()> {
        self.options.connect_timeout = timeout;
        Ok(())
    }

    /// Set initial and maximum reconnect delays in milliseconds.
    fn reconnect_delay_set(&mut self, _py: Python, min_delay: u64, max_delay: u64) -> PyResult<()> {
        self.options.reconnect_delay_set(min_delay, max_delay);
        Ok(())
    }

    /// Set TLS CA, client certificate, and private key as optional PEM bytes.
    #[pyo3(signature = (ca_pem = None, cert_pem = None, key_pem = None))]
    fn tls_set(
        &mut self,
        _py: Python,
        ca_pem: Option<Vec<u8>>,
        cert_pem: Option<Vec<u8>>,
        key_pem: Option<Vec<u8>>,
    ) -> PyResult<()> {
        self.options.tls_set(ca_pem, cert_pem, key_pem);
        Ok(())
    }

    /// Select MQTT 3.1 ("3"/"3.1"), 3.1.1 ("4"/"3.1.1"), or 5.0 ("5"/"5.0") before connecting.
    fn set_protocol_version(&mut self, _py: Python, version: &str) -> PyResult<()> {
        self.options.set_protocol_version(&self.localizer, version)
    }

    /// Set authentication credentials before connecting.
    fn username_pw_set(
        &mut self,
        _py: Python,
        username: String,
        password: Option<String>,
    ) -> PyResult<()> {
        self.options.username_pw_set(username, password);
        Ok(())
    }

    /// Set the Last Will topic, payload, QoS, and retain flag before connecting.
    fn set_will(
        &mut self,
        _py: Python,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
    ) -> PyResult<()> {
        self.options
            .set_will(&self.localizer, topic, payload, qos, retain)
    }
}
