use super::*;

fn bilingual(error: &(dyn std::error::Error + 'static), en: &str, zh: &str) {
    for (language, expected) in [(Language::English, en), (Language::SimplifiedChinese, zh)] {
        let text = super::error(&Localizer::new(language), error);
        assert!(
            text.contains(expected),
            "{text:?} should contain {expected:?}"
        );
        assert!(!text.contains("{ $"));
    }
}

#[test]
fn nested_codec_and_session_reasons_keep_their_localized_details()
-> Result<(), Box<dyn std::error::Error>> {
    use mqtt_codec::CodecError as C;
    use mqtt_session::SessionError as S;
    let id = mqtt_proto::PacketId::new(17)?;
    for (reason, en, zh) in [
        (C::MalformedRemainingLength, "remaining length", "剩余长度"),
        (
            C::InvalidFlags {
                flags: 15,
                kind: mqtt_proto::PacketKind::Connect,
            },
            "0b1111 (Connect)",
            "0b1111 (Connect)",
        ),
        (C::Truncated, "truncated", "不完整"),
        (
            C::PacketTooLarge {
                size: 1024,
                max: 512,
            },
            "1024",
            "1024",
        ),
        (C::Proto(ProtoError::InvalidUtf8), "UTF-8", "UTF-8"),
        (
            C::Io(std::io::Error::other("system detail")),
            "system detail",
            "system detail",
        ),
    ] {
        bilingual(
            &ClientError::Codec(mqtt_client::ClientCodecError::Codec(reason)),
            en,
            zh,
        );
    }
    for (reason, en, zh) in [
        (
            S::PacketIdNotInFlight(id),
            "17 is not in flight",
            "17 不在处理中",
        ),
        (S::ReceiveMaximumExceeded { quota: 7 }, "quota 7", "配额 7"),
        (S::OutboundQueueFull, "outbound queue", "出站队列"),
        (S::PacketIdInUse(id), "17 is already in use", "17 已在使用"),
        (
            S::PacketTooLarge {
                size: 1024,
                max: 512,
            },
            "1024",
            "1024",
        ),
        (
            S::QosEscalation {
                delivered: mqtt_proto::QoS::ExactlyOnce,
                subscribed: mqtt_proto::QoS::AtMostOnce,
            },
            "ExactlyOnce/AtMostOnce",
            "ExactlyOnce/AtMostOnce",
        ),
        (
            S::ProtocolError("opaque session detail"),
            "opaque session detail",
            "opaque session detail",
        ),
        (S::Proto(ProtoError::InvalidUtf8), "UTF-8", "UTF-8"),
    ] {
        bilingual(
            &ClientError::Codec(mqtt_client::ClientCodecError::Session(reason)),
            en,
            zh,
        );
    }
    Ok(())
}

#[test]
fn transport_and_tls_configuration_details_do_not_fall_back_to_english() {
    use mqtt_transport::{TlsConfigError as T, TransportError as E};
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
        bilingual(&ClientError::from(E::TlsConfig(reason)), en, zh);
    }
    for (reason, en, zh) in [
        (E::MissingHost, "missing host", "缺少主机"),
        (E::MissingPort, "missing port", "缺少端口"),
        (E::UnsupportedScheme("custom".into()), "custom", "custom"),
        (
            E::InvalidUri("opaque URI detail".into()),
            "opaque URI detail",
            "opaque URI detail",
        ),
        (E::WsSubprotocol("custom".into()), "custom", "custom"),
        (
            E::Connect("opaque connect detail".into()),
            "opaque connect detail",
            "opaque connect detail",
        ),
        (
            E::Listen("opaque listen detail".into()),
            "opaque listen detail",
            "opaque listen detail",
        ),
        (
            E::Io(std::io::Error::other("system detail")),
            "system detail",
            "system detail",
        ),
    ] {
        bilingual(&ClientError::from(reason), en, zh);
    }
}
