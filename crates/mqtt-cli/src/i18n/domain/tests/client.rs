use super::bilingual;
use mqtt_client::{ClientCodecError, ClientError};

#[test]
fn codec_variants_remain_specific_in_both_languages() {
    use mqtt_codec::CodecError as E;
    for (error, en, zh) in [
        (E::MalformedRemainingLength, "remaining length", "剩余长度"),
        (
            E::PacketTooLarge {
                size: 1024,
                max: 512,
            },
            "1024/512",
            "1024/512",
        ),
        (
            E::InvalidFlags {
                flags: 15,
                kind: mqtt_proto::PacketKind::Connect,
            },
            "0b1111 (Connect)",
            "0b1111 (Connect)",
        ),
        (E::Truncated, "truncated", "不完整"),
        (
            E::Proto(mqtt_proto::ProtoError::InvalidUtf8),
            "UTF-8",
            "UTF-8",
        ),
        (
            E::Io(std::io::Error::other("opaque system detail")),
            "opaque system detail",
            "opaque system detail",
        ),
    ] {
        bilingual(&ClientError::Codec(ClientCodecError::Codec(error)), en, zh);
    }
}

#[test]
fn session_variants_keep_packet_ids_quotas_and_qos() -> Result<(), Box<dyn std::error::Error>> {
    use mqtt_session::SessionError as E;
    let id = mqtt_proto::PacketId::new(17)?;
    for (error, en, zh) in [
        (
            E::Proto(mqtt_proto::ProtoError::InvalidUtf8),
            "UTF-8",
            "UTF-8",
        ),
        (
            E::PacketIdNotInFlight(id),
            "17 is not in flight",
            "17 不在处理中",
        ),
        (E::ReceiveMaximumExceeded { quota: 7 }, "quota 7", "配额 7"),
        (E::OutboundQueueFull, "outbound queue", "出站队列"),
        (
            E::PacketTooLarge {
                size: 1024,
                max: 512,
            },
            "1024/512",
            "1024/512",
        ),
        (E::PacketIdInUse(id), "17 is already in use", "17 已在使用"),
        (
            E::QosEscalation {
                delivered: mqtt_proto::QoS::ExactlyOnce,
                subscribed: mqtt_proto::QoS::AtMostOnce,
            },
            "ExactlyOnce/AtMostOnce",
            "ExactlyOnce/AtMostOnce",
        ),
        (
            E::ProtocolError("opaque session reason"),
            "opaque session reason",
            "opaque session reason",
        ),
    ] {
        bilingual(
            &ClientError::Codec(ClientCodecError::Session(error)),
            en,
            zh,
        );
    }
    Ok(())
}

#[test]
fn opaque_text_never_selects_a_typed_translation() {
    let error = ClientError::Codec(ClientCodecError::Opaque(
        "malformed remaining length".into(),
    ));
    bilingual(
        &error,
        "MQTT codec detail: malformed remaining length",
        "MQTT 编解码详情：malformed remaining length",
    );
}

#[test]
fn client_error_variants_are_localized_in_both_languages() -> Result<(), Box<dyn std::error::Error>>
{
    use mqtt_client::ClientError as E;
    let reason = mqtt_proto::ReasonCode::NotAuthorized;
    for error in [
        E::Rejected { reason },
        E::UnsupportedByServer { reason },
        E::SubscriptionRejected { reason },
        E::SubscriptionTimeout,
        E::ReauthenticationUnavailable,
        E::ReauthenticationInProgress,
        E::ReauthenticationTimeout,
        E::ReauthenticationRejected { reason },
        E::ReauthenticationFailed,
        E::UnsubscriptionRejected { reason },
        E::UnsubscriptionTimeout,
        E::NotConnected,
        E::OfflineQueueFull { max: 16 },
        E::OutboundQueueFull { max: 32 },
        E::PacketTooLarge {
            size: 1024,
            max: 512,
        },
        E::Io(std::io::Error::other("disk full")),
        E::Proto(mqtt_proto::ProtoError::InvalidUtf8),
        E::Codec(ClientCodecError::Opaque("codec tail".into())),
        E::ShuttingDown,
        E::ProtocolViolation,
    ] {
        bilingual(&error, "", "");
    }
    bilingual(&E::OfflineQueueFull { max: 16 }, "16", "16");
    bilingual(&E::PacketTooLarge { size: 10, max: 5 }, "10/5", "10/5");
    bilingual(&E::NotConnected, "Not connected", "尚未连接");
    bilingual(
        &E::ReauthenticationRejected { reason },
        "NotAuthorized",
        "NotAuthorized",
    );
    Ok(())
}
