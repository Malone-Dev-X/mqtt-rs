use super::Presenter;

impl Presenter<'_> {
    pub(super) fn client(&self, error: &mqtt_client::ClientError) -> String {
        use mqtt_client::ClientError as E;
        match error {
            E::Connect(v) => self.connect(v),
            E::Rejected { reason } => self.detail("cli-client-rejected", &format!("{reason:?}")),
            E::UnsupportedByServer { reason } => {
                self.detail("cli-server-feature-unavailable", &format!("{reason:?}"))
            }
            E::SubscriptionRejected { reason } => {
                self.detail("cli-subscription-rejected", &format!("{reason:?}"))
            }
            E::SubscriptionTimeout => self.text("cli-subscription-timeout"),
            E::ReauthenticationUnavailable => self.text("cli-reauth-unavailable"),
            E::ReauthenticationInProgress => self.text("cli-reauth-in-progress"),
            E::ReauthenticationTimeout => self.text("cli-reauth-timeout"),
            E::ReauthenticationRejected { reason } => {
                self.detail("cli-reauth-rejected", &format!("{reason:?}"))
            }
            E::ReauthenticationFailed => self.text("cli-reauth-failed"),
            E::UnsubscriptionRejected { reason } => {
                self.detail("cli-unsubscription-rejected", &format!("{reason:?}"))
            }
            E::UnsubscriptionTimeout => self.text("cli-unsubscription-timeout"),
            E::NotConnected => self.text("cli-not-connected"),
            E::OfflineQueueFull { max } => self.detail("cli-queue-full", &max.to_string()),
            E::OutboundQueueFull { max } => {
                self.detail("cli-outbound-queue-full", &max.to_string())
            }
            E::PacketTooLarge { size, max } => self.packet_size(*size, *max),
            E::Io(v) => self.detail("cli-io-error", &v.to_string()),
            E::Proto(v) => self.proto(v),
            E::Codec(v) => self.client_codec(v),
            E::ShuttingDown => self.text("cli-shutting-down"),
            E::ProtocolViolation => self.text("cli-proto-protocol"),
            _ => self.detail("cli-unexpected-error", &error.to_string()),
        }
    }

    pub(super) fn connect(&self, error: &mqtt_client::ClientConnectError) -> String {
        match error {
            mqtt_client::ClientConnectError::Transport(v) => self.transport(v),
            mqtt_client::ClientConnectError::Opaque(v) => self.detail("cli-connect-error", v),
            _ => self.detail("cli-connect-error", &error.to_string()),
        }
    }

    pub(super) fn client_codec(&self, error: &mqtt_client::ClientCodecError) -> String {
        match error {
            mqtt_client::ClientCodecError::Codec(v) => self.codec(v),
            mqtt_client::ClientCodecError::Session(v) => self.session(v),
            mqtt_client::ClientCodecError::Opaque(v) => self.detail("cli-codec-detail", v),
            _ => self.detail("cli-codec-detail", &error.to_string()),
        }
    }

    fn packet_size(&self, size: usize, max: u32) -> String {
        self.detail("cli-packet-too-large", &format!("{size}/{max}"))
    }

    pub(super) fn codec(&self, error: &mqtt_codec::CodecError) -> String {
        use mqtt_codec::CodecError as E;
        match error {
            E::MalformedRemainingLength => self.text("cli-codec-remaining-length"),
            E::PacketTooLarge { size, max } => self.packet_size(*size, *max),
            E::InvalidFlags { flags, kind } => self.detail(
                "cli-codec-invalid-flags",
                &format!("0b{flags:04b} ({kind:?})"),
            ),
            E::Truncated => self.text("cli-codec-truncated"),
            E::Proto(v) => self.proto(v),
            E::Io(v) => self.detail("cli-io-error", &v.to_string()),
            _ => self.detail("cli-codec-detail", &error.to_string()),
        }
    }

    pub(super) fn session(&self, error: &mqtt_session::SessionError) -> String {
        use mqtt_session::SessionError as E;
        match error {
            E::Proto(v) => self.proto(v),
            E::PacketIdNotInFlight(id) => {
                self.detail("cli-session-packet-id", &id.get().to_string())
            }
            E::ReceiveMaximumExceeded { quota } => {
                self.detail("cli-session-receive-maximum", &quota.to_string())
            }
            E::OutboundQueueFull => self.text("cli-session-outbound-full"),
            E::PacketTooLarge { size, max } => self.packet_size(*size, *max),
            E::PacketIdInUse(id) => {
                self.detail("cli-session-packet-id-in-use", &id.get().to_string())
            }
            E::QosEscalation {
                delivered,
                subscribed,
            } => self.detail(
                "cli-session-qos-escalation",
                &format!("{delivered:?}/{subscribed:?}"),
            ),
            E::ProtocolError(v) => self.detail("cli-session-protocol", v),
            _ => self.detail("cli-session-protocol", &error.to_string()),
        }
    }
}
