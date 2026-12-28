//! Validation for OTLP exporter configuration and custom CA material.

use super::error::BrokerConfigError;
use super::otlp::OtlpConfig;

impl OtlpConfig {
    /// Validate endpoint, signals, timing, headers, and CA path.
    ///
    /// # Errors
    /// Return a typed configuration error naming the invalid OTLP field.
    pub fn validate(&self) -> Result<(), BrokerConfigError> {
        let parsed =
            url::Url::parse(&self.endpoint).map_err(|_| BrokerConfigError::OtlpEndpoint)?;
        if !matches!(parsed.scheme(), "http" | "https")
            || parsed.host_str().is_none()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(BrokerConfigError::OtlpEndpoint);
        }
        if self.service_name.trim().is_empty() {
            return Err(BrokerConfigError::OtlpServiceName);
        }
        if !self.metrics && !self.logs && !self.traces {
            return Err(BrokerConfigError::OtlpNoSignals);
        }
        if self.export_interval.is_zero() {
            return Err(BrokerConfigError::OtlpExportInterval);
        }
        if self.timeout.is_zero() {
            return Err(BrokerConfigError::OtlpTimeout);
        }
        for (name, value) in &self.headers {
            let lower = name.to_ascii_lowercase();
            if name.is_empty()
                || !name.bytes().all(is_http_token_char)
                || matches!(
                    lower.as_str(),
                    "host" | "content-length" | "content-type" | "connection" | "transfer-encoding"
                )
                || value
                    .bytes()
                    .any(|byte| byte != b'\t' && !(0x20..=0x7e).contains(&byte))
            {
                return Err(BrokerConfigError::OtlpHeader);
            }
        }
        if let Some(path) = &self.tls_ca {
            if path.trim().is_empty() {
                return Err(BrokerConfigError::OtlpTlsCa);
            }
            let bytes = std::fs::read(path).map_err(|_| BrokerConfigError::OtlpTlsCa)?;
            validate_ca_pem(&bytes)?;
        }
        Ok(())
    }
}

fn validate_ca_pem(bytes: &[u8]) -> Result<(), BrokerConfigError> {
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::pem::PemObject;

    if bytes.is_empty() {
        return Err(BrokerConfigError::OtlpTlsCa);
    }
    let mut roots = rustls::RootCertStore::empty();
    let mut count = 0usize;
    for cert in CertificateDer::pem_slice_iter(bytes) {
        let cert = cert.map_err(|_| BrokerConfigError::OtlpTlsCa)?;
        roots.add(cert).map_err(|_| BrokerConfigError::OtlpTlsCa)?;
        count += 1;
    }
    if count == 0 {
        return Err(BrokerConfigError::OtlpTlsCa);
    }
    Ok(())
}

fn is_http_token_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}
