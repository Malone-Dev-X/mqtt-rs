use super::bilingual;
use mqtt_broker::{
    BrokerBuilderError as B, BrokerError, BrokerProtocolError as P, BrokerStoreError as S,
};

#[test]
fn known_broker_protocol_reasons_are_exhaustively_localized() {
    for (reason, en, zh) in [
        (P::PeerClosedBeforeConnect, "Peer closed", "对端"),
        (P::PeerReadFailed, "Reading the peer", "读取对端"),
        (P::ConnectFrameTooLarge, "exceeded the limit", "超过限制"),
        (
            P::ConnectTimeoutOrMalformed,
            "timed out or was malformed",
            "超时或格式错误",
        ),
        (P::UnprobeableConnect, "could not be detected", "无法探测"),
        (P::MalformedConnectFrame, "First frame", "首帧"),
        (
            P::AclFileRead(std::io::Error::other("private detail")),
            "--acl-file",
            "--acl-file",
        ),
        (
            P::AclFileDuplicatePrincipal,
            "duplicate principal",
            "重复的主体",
        ),
        (P::AclFileDuplicateGroup, "duplicate group", "重复的用户组"),
        (
            P::AclFileInvalidGroupName,
            "invalid group name",
            "无效的用户组名称",
        ),
        (
            P::AclFileInvalidPublishFilter,
            "publish filter",
            "发布过滤器",
        ),
        (
            P::AclFileInvalidSubscribeFilter,
            "subscribe filter",
            "订阅过滤器",
        ),
        (
            P::ConnectionAdmissionStopped,
            "admission stopped",
            "准入已停止",
        ),
        (
            P::ConnectionAdmissionTimeout,
            "admission timed out",
            "准入超时",
        ),
        (P::ZeroMaximumPacketSize, "greater than zero", "大于零"),
        (P::InvalidClientId, "Client ID is invalid", "客户端 ID 无效"),
        (
            P::ConnectionAdmissionClosed,
            "admission is closed",
            "准入已关闭",
        ),
        (
            P::OfflineDiscardLostOwnership,
            "discard lost ownership",
            "丢弃离线消息",
        ),
        (
            P::OfflineHandoffMissingExchange,
            "did not create an exchange",
            "未创建交换状态",
        ),
        (
            P::OfflineHandoffLostOwnership,
            "handoff lost ownership",
            "交接丢失所有权",
        ),
        (P::OfflineReplayClosedSession, "replay closed", "重放关闭"),
        (
            P::InitialAuthenticationCancelled,
            "Authentication failed",
            "认证失败",
        ),
        (
            P::MalformedAuthenticationPacket,
            "Authentication failed",
            "认证失败",
        ),
        (
            P::InvalidAuthenticationOutput,
            "Authentication failed",
            "认证失败",
        ),
        (
            P::AuthFileRead(std::io::Error::other("private detail")),
            "--auth-file",
            "--auth-file",
        ),
        (P::AuthFileEmptyUsers, "--auth-file", "--auth-file"),
        (
            P::AuthFileInvalidGroup {
                user: "alice".into(),
                group: "ops".into(),
            },
            "--auth-file",
            "--auth-file",
        ),
        (
            P::AuthFileInvalidUser {
                user: " alice".into(),
            },
            "user name is empty",
            "用户名不能为空",
        ),
        (
            P::AuthFileDuplicateUser {
                user: "alice".into(),
            },
            "duplicate user name",
            "重复的用户名",
        ),
        (
            P::StoredOutboundMissingPacketId,
            "has no packet ID",
            "缺少报文 ID",
        ),
        (
            P::StoredOutboundExceedsBudget,
            "exceeds session budget",
            "超过会话预算",
        ),
        (
            P::SessionSetupTimeout,
            "Session setup timed out",
            "会话设置超时",
        ),
        (
            P::ConnectionShutdownDeadlineExceeded,
            "exceeded its deadline",
            "超出期限",
        ),
        (
            P::RetainedDeliveryClosedSession,
            "Retained delivery",
            "保留消息投递",
        ),
    ] {
        bilingual(&BrokerError::Protocol(reason), en, zh);
    }
}

#[test]
fn json_profile_failures_remain_generic() -> Result<(), Box<dyn std::error::Error>> {
    let json_error = || {
        serde_json::from_str::<serde_json::Value>("{")
            .err()
            .ok_or("invalid JSON accepted")
    };
    bilingual(
        &BrokerError::Protocol(P::AclFileJson(json_error()?)),
        "--acl-file",
        "--acl-file",
    );
    bilingual(
        &BrokerError::Protocol(P::AuthFileJson(json_error()?)),
        "--auth-file",
        "--auth-file",
    );
    Ok(())
}

#[test]
fn store_and_builder_details_keep_their_own_categories() {
    for (reason, en, zh) in [
        (
            S::Backend(Box::new(std::io::Error::other("dependency cause"))),
            "Storage backend failed",
            "存储后端失败",
        ),
        (S::CorruptRecord, "record is corrupt", "记录损坏"),
        (S::OutboundMissingPacketId, "outbound exchange", "出站交换"),
        (S::InboundMissingPacketId, "inbound exchange", "入站交换"),
        (S::LockPoisoned, "lock is poisoned", "锁中毒"),
        (S::BackendUnavailable, "redb-store", "redb-store"),
        (
            S::LegacyQueue {
                client_id: "saved-client".into(),
            },
            "saved-client",
            "saved-client",
        ),
        (
            S::Opaque("backend-specific detail".into()),
            "backend-specific detail",
            "backend-specific detail",
        ),
    ] {
        bilingual(&BrokerError::Store(reason), en, zh);
    }
    for (reason, en, zh) in [
        (B::MissingRouter, "requires a router", "缺少路由器"),
        (
            B::MissingConfig,
            "configuration is missing",
            "缺少消息代理配置",
        ),
        (
            B::Opaque("custom builder detail".into()),
            "custom builder detail",
            "custom builder detail",
        ),
        (
            B::UnknownListener("mqtt://127.0.0.1:19999".into()),
            "does not match a configured listener",
            "不匹配已配置的监听器",
        ),
    ] {
        bilingual(&BrokerError::Builder(reason), en, zh);
    }
    bilingual(
        &BrokerError::Ops("invalid token".into()),
        "Operations endpoint failed",
        "运维端点失败",
    );
    bilingual(
        &BrokerError::Otlp("invalid CA".into()),
        "OTLP exporter failed",
        "OTLP 导出失败",
    );
    bilingual(
        &BrokerError::Transport(mqtt_broker::BrokerTransportError::Codec(
            mqtt_codec::CodecError::Truncated,
        )),
        "truncated",
        "不完整",
    );
    bilingual(
        &BrokerError::Transport(mqtt_broker::BrokerTransportError::Transport(
            mqtt_transport::TransportError::MissingHost,
        )),
        "missing host",
        "缺少主机",
    );
}
