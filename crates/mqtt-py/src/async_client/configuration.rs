//! Connection options set before the engine starts.

use super::AsyncClient;
use pyo3::prelude::*;

#[pymethods]
impl AsyncClient {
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

    /// Select MQTT 3.1 ("3"/"3.1"), 3.1.1 ("4"/"3.1.1"), or 5.0 ("5"/"5.0") before connecting.
    fn set_protocol_version(&mut self, _py: Python, version: &str) -> PyResult<()> {
        self.options.set_protocol_version(&self.localizer, version)
    }
}
