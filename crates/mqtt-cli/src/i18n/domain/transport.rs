use super::Presenter;

impl Presenter<'_> {
    pub(super) fn transport(&self, error: &mqtt_transport::TransportError) -> String {
        use mqtt_transport::TransportError as E;
        match error {
            E::MissingHost => self.text("cli-uri-host"),
            E::MissingPort => self.text("cli-uri-port"),
            E::UnsupportedScheme(v) => self.detail("cli-uri-scheme", v),
            E::InvalidUri(v) => self.detail("cli-uri-invalid", v),
            E::TlsConfig(v) => self.tls_config(v),
            E::TlsMaterial(v) => self.detail("cli-tls-material", &v.to_string()),
            E::WsSubprotocol(v) => self.detail("cli-ws-subprotocol", v),
            E::Connect(v) => self.detail("cli-connect-error", v),
            E::Listen(v) => self.detail("cli-listen-error", v),
            E::Io(v) => self.detail("cli-io-error", &v.to_string()),
            _ => self.detail("cli-unexpected-error", &error.to_string()),
        }
    }

    pub(super) fn tls_config(&self, error: &mqtt_transport::TlsConfigError) -> String {
        use mqtt_transport::TlsConfigError as E;
        let id = match error {
            E::MissingCertificate => "cli-tls-missing-certificate",
            E::EmptyCertificate => "cli-tls-empty-certificate",
            E::NoCertificates => "cli-tls-no-certificates",
            E::MissingPrivateKey => "cli-tls-missing-key",
            E::EmptyPrivateKey => "cli-tls-empty-key",
            E::NoPrivateKey => "cli-tls-no-key",
            E::EmptyCa => "cli-tls-empty-ca",
            E::NoCaCertificates => "cli-tls-no-ca",
            E::EmptyClientCa => "cli-tls-empty-client-ca",
            E::NoClientCaCertificates => "cli-tls-no-client-ca",
            _ => return self.detail("cli-unexpected-error", &error.to_string()),
        };
        self.text(id)
    }
}
