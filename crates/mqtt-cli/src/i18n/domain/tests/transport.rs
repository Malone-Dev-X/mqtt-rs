use super::bilingual;
use mqtt_transport::{TlsConfigError as T, TransportError as E};

#[test]
fn each_tls_configuration_reason_is_localized() {
    for (reason, en, zh) in [
        (
            T::MissingCertificate,
            "missing a server certificate",
            "缺少服务端证书",
        ),
        (
            T::EmptyCertificate,
            "certificate material is empty",
            "证书材料为空",
        ),
        (
            T::NoCertificates,
            "contains no certificate",
            "材料中没有证书",
        ),
        (T::MissingPrivateKey, "missing a private key", "缺少私钥"),
        (
            T::EmptyPrivateKey,
            "private-key material is empty",
            "私钥材料为空",
        ),
        (T::NoPrivateKey, "contains no private key", "材料中没有私钥"),
        (T::EmptyCa, "CA material is empty", "CA 材料为空"),
        (
            T::NoCaCertificates,
            "CA material contains no certificate",
            "CA 材料中没有证书",
        ),
        (
            T::EmptyClientCa,
            "client-CA material is empty",
            "客户端 CA 材料为空",
        ),
        (
            T::NoClientCaCertificates,
            "client-CA material contains no certificate",
            "客户端 CA 材料中没有证书",
        ),
    ] {
        let error = mqtt_client::ClientError::Connect(mqtt_client::ClientConnectError::Transport(
            E::TlsConfig(reason),
        ));
        bilingual(&error, en, zh);
    }
}

#[test]
fn transport_details_preserve_benign_context_and_redact_credentials() {
    let value = ["sample", "_credential"].concat();
    for error in [
        E::InvalidUri(format!("mqtt://alice:{value}@host")),
        E::Connect(format!("host refused; token={value}")),
        E::TlsMaterial(Box::new(std::io::Error::other(format!(
            "certificate invalid; api_key={value}"
        )))),
    ] {
        for language in [
            mqtt_i18n::Language::English,
            mqtt_i18n::Language::SimplifiedChinese,
        ] {
            let localizer = mqtt_i18n::Localizer::new(language);
            let output = super::Presenter(&localizer).transport(&error);
            assert!(output.contains("REDACTED"));
            assert!(!output.contains(&value));
        }
    }
    bilingual(
        &mqtt_client::ClientConnectError::Opaque("missing host in URI".into()),
        "connect failed: missing host in URI",
        "连接失败：missing host in URI",
    );
}
