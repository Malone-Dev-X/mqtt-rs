use super::Presenter;

pub(super) fn private_protocol(error: &mqtt_broker::BrokerProtocolError) -> bool {
    use mqtt_broker::BrokerProtocolError as E;
    matches!(
        error,
        E::AclFileRead(_)
            | E::AclFileJson(_)
            | E::AclFileDuplicatePrincipal
            | E::AclFileDuplicateGroup
            | E::AclFileInvalidGroupName
            | E::AclFileInvalidPublishFilter
            | E::AclFileInvalidSubscribeFilter
            | E::InvalidReloadConfig
            | E::InitialAuthenticationCancelled
            | E::MalformedAuthenticationPacket
            | E::InvalidAuthenticationOutput
            | E::AuthFileRead(_)
            | E::AuthFileJson(_)
            | E::AuthFileEmptyUsers
    )
}

impl Presenter<'_> {
    pub(super) fn broker(&self, error: &mqtt_broker::BrokerError) -> String {
        use mqtt_broker::BrokerError as E;
        match error {
            E::Protocol(v) => self.broker_protocol(v),
            E::Transport(v) => self.broker_transport(v),
            E::Listen { addr, source } => {
                self.detail("cli-listen-error", &format!("{addr}: {source}"))
            }
            E::AuthenticationFailed => self.text("cli-auth-failed"),
            E::AclDenied(_) => self.text("cli-acl-denied"),
            E::SessionTakenOver(id) => self.detail("cli-session-taken-over", id),
            E::SlowConsumer => self.text("cli-slow-consumer"),
            E::RetainedQuota => self.text("cli-retained-quota"),
            E::ShuttingDown => self.text("cli-shutting-down"),
            E::Store(v) => self.store(v),
            E::Builder(v) => self.builder(v),
            // The CLI always opts out of the library guard for its dev path, so this arm is
            // defensive; reuse the existing production-unsafe wording.
            E::UnsafeListener => self.text("cli-broker-unsafe"),
            E::Ops(v) => self.detail("cli-ops-error", v),
            E::Otlp(v) => self.detail("cli-otlp-error", v),
            _ => self.detail("cli-unexpected-error", &error.to_string()),
        }
    }

    pub(super) fn broker_transport(&self, error: &mqtt_broker::BrokerTransportError) -> String {
        match error {
            mqtt_broker::BrokerTransportError::Transport(v) => self.transport(v),
            mqtt_broker::BrokerTransportError::Codec(v) => self.codec(v),
            _ => self.detail("cli-unexpected-error", &error.to_string()),
        }
    }

    pub(super) fn broker_protocol(&self, error: &mqtt_broker::BrokerProtocolError) -> String {
        use mqtt_broker::BrokerProtocolError as E;
        let id = match error {
            E::PeerClosedBeforeConnect => "cli-broker-peer-closed",
            E::PeerReadFailed => "cli-broker-peer-read",
            E::ConnectFrameTooLarge => "cli-broker-connect-too-large",
            E::ConnectTimeoutOrMalformed => "cli-broker-connect-malformed",
            E::UnprobeableConnect => "cli-broker-connect-unprobeable",
            E::MalformedConnectFrame => "cli-broker-connect-frame",
            E::AclFileRead(_) | E::AclFileJson(_) => "cli-acl-file-generic",
            E::AclFileDuplicatePrincipal => "cli-acl-file-duplicate",
            E::AclFileDuplicateGroup => "cli-acl-file-duplicate-group",
            E::AclFileInvalidGroupName => "cli-acl-file-invalid-group",
            E::AclFileInvalidPublishFilter => "cli-acl-file-publish-filter",
            E::AclFileInvalidSubscribeFilter => "cli-acl-file-subscribe-filter",
            E::InvalidReloadConfig => "cli-broker-invalid-reload",
            E::ConnectionAdmissionStopped => "cli-broker-admission-stopped",
            E::ConnectionAdmissionTimeout => "cli-broker-admission-timeout",
            E::ZeroMaximumPacketSize => "cli-broker-zero-packet-size",
            E::InvalidClientId => "cli-broker-invalid-client-id",
            E::ConnectionAdmissionClosed => "cli-broker-admission-closed",
            E::OfflineDiscardLostOwnership => "cli-broker-offline-discard",
            E::OfflineHandoffMissingExchange => "cli-broker-offline-exchange",
            E::OfflineHandoffLostOwnership => "cli-broker-offline-ownership",
            E::OfflineReplayClosedSession => "cli-broker-offline-closed",
            E::InitialAuthenticationCancelled
            | E::MalformedAuthenticationPacket
            | E::InvalidAuthenticationOutput => "cli-auth-failed",
            E::AuthFileRead(_) | E::AuthFileJson(_) | E::AuthFileEmptyUsers => {
                "cli-auth-file-generic"
            }
            E::AuthFileLegacyPlaintext { .. } => "cli-auth-file-legacy",
            E::AuthFileMalformedEntry { .. } => "cli-auth-file-malformed",
            E::AuthFileInvalidGroup { .. } => "cli-auth-file-invalid-group",
            E::AuthFileInvalidUser { .. } => "cli-auth-file-invalid-user",
            E::AuthFileDuplicateUser { .. } => "cli-auth-file-duplicate-user",
            E::StoredOutboundMissingPacketId => "cli-broker-stored-packet-id",
            E::StoredOutboundExceedsBudget => "cli-broker-stored-budget",
            E::SessionSetupTimeout => "cli-broker-session-setup-timeout",
            E::ConnectionShutdownDeadlineExceeded => "cli-broker-shutdown-timeout",
            E::RetainedDeliveryClosedSession => "cli-broker-retained-closed",
            _ => return self.detail("cli-unexpected-error", &error.to_string()),
        };
        self.text(id)
    }

    pub(super) fn store(&self, error: &mqtt_broker::BrokerStoreError) -> String {
        use mqtt_broker::BrokerStoreError as E;
        match error {
            E::Backend(_) => self.text("cli-store-backend"),
            E::CorruptRecord => self.text("cli-store-corrupt"),
            E::OutboundMissingPacketId => self.text("cli-store-outbound-id"),
            E::InboundMissingPacketId => self.text("cli-store-inbound-id"),
            E::LockPoisoned => self.text("cli-store-lock"),
            E::BackendUnavailable => self.text("cli-store-unavailable"),
            E::LegacyQueue { client_id } => self.detail("cli-store-legacy", client_id),
            E::Opaque(v) => self.detail("cli-store-detail", v),
            _ => self.detail("cli-store-detail", &error.to_string()),
        }
    }

    pub(super) fn builder(&self, error: &mqtt_broker::BrokerBuilderError) -> String {
        match error {
            mqtt_broker::BrokerBuilderError::MissingRouter => self.text("cli-builder-router"),
            mqtt_broker::BrokerBuilderError::MissingConfig => self.text("cli-builder-config"),
            mqtt_broker::BrokerBuilderError::UnknownListener(v) => {
                self.detail("cli-builder-unknown-listener", v)
            }
            mqtt_broker::BrokerBuilderError::Opaque(v) => self.detail("cli-builder-detail", v),
            _ => self.detail("cli-builder-detail", &error.to_string()),
        }
    }
}
